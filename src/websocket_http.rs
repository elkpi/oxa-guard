use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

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
use crate::proxy::{Proxy, ProxyError, filter_request_headers};
use crate::sse::SseParser;
use crate::websocket::{
    ClientData, CreateProcessor, LogicalRequestGuard, PreparedCreate, ResponseRewrite, WsClose,
    WsConnectionError, WsMessage, WsPeer, WsRequestError, is_terminal_event,
    logical_outcome_for_terminal, patch_response_event, record_websocket_connection_finished,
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
    max_frame_bytes: usize,
}

impl HttpResponseConverter {
    pub fn new(response: ResponseRewrite) -> Self {
        Self {
            parser: SseParser::new(),
            rewrite: response,
            created: None,
            saw_terminal: false,
            max_frame_bytes: usize::MAX,
        }
    }

    pub fn with_max_frame_bytes(mut self, limit: usize) -> Self {
        self.max_frame_bytes = limit;
        self.parser = std::mem::take(&mut self.parser).with_max_frame_bytes(limit);
        self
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
        if self.parser.is_overflowed() {
            return Err(WsConnectionError::MessageTooLarge);
        }
        let frames = self.parser.push(chunk);
        if self.parser.is_overflowed() {
            return Err(WsConnectionError::MessageTooLarge);
        }
        let mut events = Vec::new();
        for frame in frames {
            // Once a terminal event is produced in this chunk, remaining bytes belong to the tail drain.
            if self.saw_terminal {
                break;
            }
            events.extend(self.push_frame(frame)?);
        }
        if events
            .iter()
            .any(|event| event.payload.len() > self.max_frame_bytes)
        {
            return Err(WsConnectionError::MessageTooLarge);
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
        if payload.len() > self.max_frame_bytes {
            return Err(WsConnectionError::MessageTooLarge);
        }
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

    pub fn finish(mut self) -> Result<Vec<ConvertedEvent>, WsConnectionError> {
        let mut events = Vec::new();
        if !self.saw_terminal
            && let Some(frame) = self.parser.finish()
        {
            events.extend(self.push_frame(frame)?);
        }
        if self.saw_terminal {
            Ok(events)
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
        let status = object
            .get("status")
            .and_then(Value::as_str)
            .unwrap_or("completed");
        let mut events = vec![json_converted_event(
            json!({"type": "response.created", "response": response.clone()}),
            &rewrite,
            false,
        )?];
        match status {
            "completed" => {
                if let Some(items) = object.get("output").and_then(Value::as_array) {
                    for (index, item) in items.iter().enumerate() {
                        if !item.is_object() {
                            return Err(WsConnectionError::Protocol(
                                "JSON response output item must be an object".to_string(),
                            ));
                        }
                        events.push(json_converted_event(
                            json!({"type": "response.output_item.done", "output_index": index, "item": item.clone()}),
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
            "failed" => {
                events.push(json_converted_event(
                    json!({"type": "response.failed", "response": response}),
                    &rewrite,
                    true,
                )?);
                Ok(events)
            }
            "incomplete" | "cancelled" => {
                let mut body = response.clone();
                if status == "cancelled"
                    && let Some(resp_obj) = body.as_object_mut()
                {
                    let details = resp_obj
                        .entry("incomplete_details")
                        .or_insert_with(|| json!({}));
                    if let Some(details_obj) = details.as_object_mut() {
                        details_obj
                            .entry("reason")
                            .or_insert_with(|| Value::String("cancelled".to_string()));
                    }
                }
                events.push(json_converted_event(
                    json!({"type": "response.incomplete", "response": body}),
                    &rewrite,
                    true,
                )?);
                Ok(events)
            }
            _ => Err(WsConnectionError::Protocol(
                "upstream JSON response status is not terminal".to_string(),
            )),
        }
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
    let object = create.value.as_object().ok_or_else(|| {
        WsRequestError::new(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "request message must be a JSON object",
        )
    })?;

    if let Some(generate) = object.get("generate")
        && !generate.is_boolean()
    {
        return Err(WsRequestError::new(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "generate must be a boolean",
        ));
    }
    if let Some(previous) = object.get("previous_response_id")
        && !(previous.is_string() || previous.is_null())
    {
        return Err(WsRequestError::new(
            StatusCode::BAD_REQUEST,
            "invalid_request_error",
            "previous_response_id must be a string or null",
        ));
    }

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

    let mut body_object = object.clone();
    body_object.remove("type");
    body_object.remove("generate");
    body_object.remove("previous_response_id");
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

    let path_and_query = match processor.query().filter(|q| !q.is_empty()) {
        Some(query) => format!("{}?{query}", processor.path()),
        None => processor.path().to_string(),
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

enum InflightExit {
    ToIdle,
    CloseConnection,
    SwitchToCreate(Box<PreparedCreate>),
}

type UpstreamSendFuture =
    Pin<Box<dyn Future<Output = Result<reqwest::Response, ProxyError>> + Send>>;
type ByteStream =
    Pin<Box<dyn futures_util::Stream<Item = Result<bytes::Bytes, reqwest::Error>> + Send>>;

enum StreamMode {
    Sse(HttpResponseConverter),
    Json(BytesMut, Option<Value>),
    ErrorBody(StatusCode, HeaderMap, BytesMut),
    Draining { drained: usize },
}

enum InflightSource {
    Sending(UpstreamSendFuture),
    Body {
        stream: ByteStream,
        mode: StreamMode,
    },
    Done,
}

enum UpstreamStep {
    Headers(Result<reqwest::Response, ProxyError>),
    Chunk(Option<Result<bytes::Bytes, reqwest::Error>>),
}

async fn poll_upstream_once(source: &mut InflightSource) -> UpstreamStep {
    match source {
        InflightSource::Sending(fut) => UpstreamStep::Headers(fut.as_mut().await),
        InflightSource::Body { stream, .. } => UpstreamStep::Chunk(stream.next().await),
        InflightSource::Done => std::future::pending::<UpstreamStep>().await,
    }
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
    record_websocket_connection_finished(&metrics, "http_sse", &result);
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
        metrics.record_websocket_error("shutdown");
        let _ = send_close(&mut downstream, 1001, "shutdown").await;
        return Ok(());
    }
    loop {
        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    metrics.record_websocket_error("shutdown");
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
                        if matches!(error, WsConnectionError::MessageTooLarge) {
                            let _ = send_close(&mut downstream, 1009, "message too big").await;
                        }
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
                            ClientData::Create(mut create) => {
                                loop {
                                    match handle_create(
                                        &mut downstream,
                                        &processor,
                                        &proxy,
                                        create,
                                        &shutdown,
                                        &metrics,
                                        max_body_bytes,
                                    )
                                    .await?
                                    {
                                        InflightExit::ToIdle => break,
                                        InflightExit::CloseConnection => return Ok(()),
                                        InflightExit::SwitchToCreate(next) => {
                                            create = next;
                                            continue;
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

fn finish_guard(guard: &mut Option<LogicalRequestGuard>, outcome: &str) {
    if let Some(guard) = guard.take() {
        guard.finish_with(outcome);
    }
}

#[allow(clippy::too_many_arguments)]
async fn handle_create<D: WsPeer>(
    downstream: &mut D,
    processor: &CreateProcessor,
    proxy: &Arc<Proxy>,
    create: Box<PreparedCreate>,
    shutdown: &watch::Receiver<bool>,
    metrics: &Arc<Metrics>,
    max_body_bytes: usize,
) -> Result<InflightExit, WsConnectionError> {
    metrics.requests_total.inc();
    let request_guard = LogicalRequestGuard::new(metrics, "http_sse", &create.route);
    let action = match prepare_http_action(processor, &create) {
        Ok(action) => action,
        Err(error) => {
            metrics.errors_total.inc();
            send_json_value(downstream, &error.to_wrapped_error()).await?;
            request_guard.finish_with("failed");
            return Ok(InflightExit::ToIdle);
        }
    };
    match action {
        HttpCreateAction::Warmup { created, completed } => {
            metrics.record_websocket_warmup_emulated();
            send_json_value(downstream, &created).await?;
            send_json_value(downstream, &completed).await?;
            request_guard.finish();
            Ok(InflightExit::ToIdle)
        }
        HttpCreateAction::FullRetry { error } => {
            metrics.record_websocket_full_retry();
            send_json_value(downstream, &error).await?;
            request_guard.finish();
            Ok(InflightExit::ToIdle)
        }
        HttpCreateAction::Forward { request } => {
            let route = create.route.clone();
            let rewrite = create.response.clone();
            drive_inflight(
                downstream,
                processor,
                proxy,
                request,
                &route,
                rewrite,
                shutdown.clone(),
                metrics,
                request_guard,
                max_body_bytes,
            )
            .await
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn drive_inflight<D: WsPeer>(
    downstream: &mut D,
    processor: &CreateProcessor,
    proxy: &Arc<Proxy>,
    request: Request,
    route: &crate::config::RouteConfig,
    rewrite: ResponseRewrite,
    mut shutdown: watch::Receiver<bool>,
    metrics: &Arc<Metrics>,
    request_guard: LogicalRequestGuard,
    max_body_bytes: usize,
) -> Result<InflightExit, WsConnectionError> {
    let idle_timeout = processor.config().server.stream_idle_timeout;
    let mut deadline = Instant::now() + idle_timeout;
    let mut tail_deadline: Option<Instant> = None;
    let proxy_owned = Arc::clone(proxy);
    let route_owned = route.clone();
    let mut source = InflightSource::Sending(Box::pin(async move {
        proxy_owned.forward_upstream(request, &route_owned).await
    }));
    let mut guard = Some(request_guard);

    loop {
        let sleep_until_deadline = tail_deadline.unwrap_or(deadline);
        let timeout = sleep_until(sleep_until_deadline);
        tokio::pin!(timeout);

        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    metrics.record_websocket_error("shutdown");
                    let _ = send_close(downstream, 1001, "shutdown").await;
                    return Ok(InflightExit::CloseConnection);
                }
            }
            _ = &mut timeout => {
                if tail_deadline.is_some() {
                    return Ok(InflightExit::ToIdle);
                }
                metrics.errors_total.inc();
                let _ = send_close(downstream, 1001, "idle timeout").await;
                return Err(WsConnectionError::Protocol(
                    "HTTP upstream stream idle timeout".to_string(),
                ));
            }
            client_message = downstream.recv() => {
                let message = match client_message {
                    Ok(Some(message)) => message,
                    Ok(None) => return Ok(InflightExit::CloseConnection),
                    Err(error) => {
                        metrics.errors_total.inc();
                        if matches!(error, WsConnectionError::MessageTooLarge) {
                            let _ = send_close(downstream, 1009, "message too big").await;
                        }
                        return Err(error);
                    }
                };
                match message {
                    WsMessage::Ping(payload) => {
                        downstream.send(WsMessage::Pong(payload)).await?;
                    }
                    WsMessage::Pong(_) => {}
                    WsMessage::Close(_) => return Ok(InflightExit::CloseConnection),
                    WsMessage::Binary(_) => {
                        metrics.errors_total.inc();
                        let _ = send_close(downstream, 1003, "binary unsupported").await;
                        return Err(WsConnectionError::Protocol(
                            "binary websocket message unsupported".to_string(),
                        ));
                    }
                    WsMessage::Text(raw) => {
                        if raw.len() > max_body_bytes {
                            metrics.errors_total.inc();
                            let _ = send_close(downstream, 1009, "message too big").await;
                            return Err(WsConnectionError::MessageTooLarge);
                        }
                        match processor.process(raw) {
                            Err(error) => {
                                metrics.errors_total.inc();
                                send_json_value(downstream, &error.to_wrapped_error()).await?;
                            }
                            Ok(ClientData::Create(create)) => {
                                let is_draining = matches!(
                                    &source,
                                    InflightSource::Body { mode: StreamMode::Draining { .. }, .. }
                                );
                                if is_draining {
                                    // The previous request's terminal event is already delivered;
                                    // stop draining its tail and serve the new create immediately.
                                    return Ok(InflightExit::SwitchToCreate(create));
                                }
                                metrics.errors_total.inc();
                                let _ = send_close(downstream, 1008, "pipelined create").await;
                                return Err(WsConnectionError::Protocol(
                                    "concurrent response.create on one HTTP stream".to_string(),
                                ));
                            }
                            Ok(ClientData::Interrupt { response_id, .. }) => {
                                let matching_created = match &source {
                                    InflightSource::Body { mode: StreamMode::Sse(conv), .. } => conv
                                        .created_template()
                                        .filter(|created| {
                                            created
                                                .get("response")
                                                .and_then(|r| r.get("id"))
                                                .and_then(Value::as_str)
                                                .is_some_and(|id| id == response_id)
                                        })
                                        .cloned(),
                                    _ => None,
                                };
                                if let Some(created) = matching_created {
                                    // Cancel the upstream HTTP transport BEFORE acknowledging.
                                    drop(std::mem::replace(&mut source, InflightSource::Done));
                                    metrics.record_websocket_interrupt_transport_cancelled();
                                    match interrupted_events(&created, &response_id, &rewrite) {
                                        Ok([accepted, incomplete]) => {
                                            send_json_value(downstream, &accepted).await?;
                                            send_json_value(downstream, &incomplete).await?;
                                        }
                                        Err(error) => {
                                            metrics.errors_total.inc();
                                            tracing::warn!(%error, "failed to build interrupted events");
                                            send_json_value(
                                                downstream,
                                                &interrupt_failed(&response_id),
                                            )
                                            .await?;
                                        }
                                    }
                                    finish_guard(&mut guard, "completed");
                                    return Ok(InflightExit::ToIdle);
                                } else {
                                    // Stale/unknown or template-less interrupt: fail only this interrupt,
                                    // keep the active request and stream running.
                                    send_json_value(downstream, &interrupt_failed(&response_id)).await?;
                                }
                            }
                        }
                    }
                }
            }
            upstream_step = poll_upstream_once(&mut source) => {
                match upstream_step {
                    UpstreamStep::Headers(result) => {
                        let upstream = match result {
                            Ok(upstream) => upstream,
                            Err(_) => {
                                metrics.errors_total.inc();
                                send_ws_error(
                                    downstream,
                                    StatusCode::BAD_GATEWAY,
                                    "upstream_error",
                                    "upstream request failed",
                                )
                                .await?;
                                finish_guard(&mut guard, "failed");
                                return Ok(InflightExit::ToIdle);
                            }
                        };
                        deadline = Instant::now() + idle_timeout;
                        let status = upstream.status();
                        let headers = upstream.headers().clone();
                        let stream: ByteStream = Box::pin(upstream.bytes_stream());
                        if !status.is_success() {
                            source = InflightSource::Body {
                                stream,
                                mode: StreamMode::ErrorBody(status, headers, BytesMut::new()),
                            };
                            continue;
                        }
                        let content_type = headers
                            .get(CONTENT_TYPE)
                            .and_then(|value| value.to_str().ok())
                            .unwrap_or("")
                            .trim()
                            .to_ascii_lowercase();
                        if content_type.starts_with("text/event-stream") {
                            let converter = HttpResponseConverter::new(rewrite.clone())
                                .with_max_frame_bytes(max_body_bytes);
                            let metadata = HttpResponseConverter::metadata_event(&headers);
                            if let Some(metadata) = metadata {
                                send_json_value(downstream, &metadata).await?;
                            }
                            source = InflightSource::Body {
                                stream,
                                mode: StreamMode::Sse(converter),
                            };
                        } else if content_type.starts_with("application/json") {
                            source = InflightSource::Body {
                                stream,
                                mode: StreamMode::Json(
                                    BytesMut::new(),
                                    HttpResponseConverter::metadata_event(&headers),
                                ),
                            };
                        } else {
                            metrics.errors_total.inc();
                            send_ws_error(
                                downstream,
                                StatusCode::BAD_GATEWAY,
                                "upstream_response_invalid",
                                "unsupported upstream response content-type",
                            )
                            .await?;
                            finish_guard(&mut guard, "failed");
                            return Ok(InflightExit::ToIdle);
                        }
                    }
                    UpstreamStep::Chunk(chunk) => {
                        let is_draining = matches!(
                            &source,
                            InflightSource::Body { mode: StreamMode::Draining { .. }, .. }
                        );
                        match chunk {
                            None => {
                                if is_draining {
                                    return Ok(InflightExit::ToIdle);
                                }
                                let mode = match std::mem::replace(&mut source, InflightSource::Done) {
                                    InflightSource::Body { mode, .. } => mode,
                                    _ => unreachable!(),
                                };
                                match mode {
                                    StreamMode::ErrorBody(status, headers, buf) => {
                                        metrics.errors_total.inc();
                                        let event = http_wrapped_error(status, &headers, &buf);
                                        send_json_value(downstream, &event).await?;
                                        finish_guard(&mut guard, "failed");
                                        return Ok(InflightExit::ToIdle);
                                    }
                                    StreamMode::Json(buf, metadata) => {
                                        let parsed: Result<Value, _> = serde_json::from_slice(&buf);
                                        match parsed {
                                            Ok(value) => match HttpResponseConverter::from_json(value, rewrite.clone()) {
                                                Ok(events) => {
                                                    if events.iter().any(|e| e.payload.len() > max_body_bytes) {
                                                        metrics.errors_total.inc();
                                                        let _ = send_close(downstream, 1009, "message too big").await;
                                                        return Err(WsConnectionError::MessageTooLarge);
                                                    }
                                                    let outcome = events
                                                        .iter()
                                                        .rev()
                                                        .find(|e| e.terminal)
                                                        .map(|e| logical_outcome_for_terminal(&e.value))
                                                        .unwrap_or("completed");
                                                    if let Some(metadata) = metadata {
                                                        send_json_value(downstream, &metadata).await?;
                                                    }
                                                    for event in events {
                                                        downstream.send(WsMessage::Text(event.payload)).await?;
                                                    }
                                                    finish_guard(&mut guard, outcome);
                                                    return Ok(InflightExit::ToIdle);
                                                }
                                                Err(_) => {
                                                    metrics.errors_total.inc();
                                                    send_ws_error(
                                                        downstream,
                                                        StatusCode::BAD_GATEWAY,
                                                        "upstream_response_invalid",
                                                        "upstream JSON response is invalid",
                                                    )
                                                    .await?;
                                                    finish_guard(&mut guard, "failed");
                                                    return Ok(InflightExit::ToIdle);
                                                }
                                            },
                                            Err(_) => {
                                                metrics.errors_total.inc();
                                                send_ws_error(
                                                    downstream,
                                                    StatusCode::BAD_GATEWAY,
                                                    "upstream_response_invalid",
                                                    "upstream response is not valid JSON",
                                                )
                                                .await?;
                                                finish_guard(&mut guard, "failed");
                                                return Ok(InflightExit::ToIdle);
                                            }
                                        }
                                    }
                                    StreamMode::Sse(converter) => match converter.finish() {
                                        Ok(events) => {
                                            if events.iter().any(|e| e.payload.len() > max_body_bytes) {
                                                metrics.errors_total.inc();
                                                let _ = send_close(downstream, 1009, "message too big").await;
                                                return Err(WsConnectionError::MessageTooLarge);
                                            }
                                            let outcome = events
                                                .iter()
                                                .rev()
                                                .find(|e| e.terminal)
                                                .map(|e| logical_outcome_for_terminal(&e.value))
                                                .unwrap_or("completed");
                                            for event in events {
                                                downstream.send(WsMessage::Text(event.payload)).await?;
                                            }
                                            finish_guard(&mut guard, outcome);
                                            return Ok(InflightExit::ToIdle);
                                        }
                                        Err(_) => {
                                            metrics.errors_total.inc();
                                            send_ws_error(
                                                downstream,
                                                StatusCode::BAD_GATEWAY,
                                                "stream_error",
                                                "upstream SSE ended before terminal event",
                                            )
                                            .await?;
                                            finish_guard(&mut guard, "failed");
                                            return Ok(InflightExit::ToIdle);
                                        }
                                    },
                                    StreamMode::Draining { .. } => return Ok(InflightExit::ToIdle),
                                }
                            }
                            Some(Err(_)) => {
                                if is_draining {
                                    return Ok(InflightExit::ToIdle);
                                }
                                metrics.errors_total.inc();
                                send_ws_error(
                                    downstream,
                                    StatusCode::BAD_GATEWAY,
                                    "stream_error",
                                    "upstream stream read failed",
                                )
                                .await?;
                                finish_guard(&mut guard, "failed");
                                return Ok(InflightExit::ToIdle);
                            }
                            Some(Ok(bytes)) => {
                                deadline = Instant::now() + idle_timeout;
                                if is_draining {
                                    if let InflightSource::Body { mode: StreamMode::Draining { drained }, .. } = &mut source {
                                        *drained = drained.saturating_add(bytes.len());
                                        if *drained > max_body_bytes {
                                            return Ok(InflightExit::ToIdle);
                                        }
                                    }
                                    continue;
                                }
                                // Handle non-draining modes; restore stream on non-terminal chunks.
                                let (saved_stream, mode) = match std::mem::replace(&mut source, InflightSource::Done) {
                                    InflightSource::Body { stream, mode } => (stream, mode),
                                    _ => unreachable!(),
                                };
                                match mode {
                                    StreamMode::Draining { drained } => {
                                        let total = drained.saturating_add(bytes.len());
                                        source = InflightSource::Body {
                                            stream: saved_stream,
                                            mode: StreamMode::Draining { drained: total },
                                        };
                                        if total > max_body_bytes {
                                            return Ok(InflightExit::ToIdle);
                                        }
                                        continue;
                                    }
                                    StreamMode::ErrorBody(status, headers, mut buf) => {
                                        buf.extend_from_slice(&bytes);
                                        if buf.len() > max_body_bytes {
                                            metrics.errors_total.inc();
                                            let event = http_wrapped_error(status, &headers, &buf);
                                            send_json_value(downstream, &event).await?;
                                            finish_guard(&mut guard, "failed");
                                            return Ok(InflightExit::ToIdle);
                                        }
                                        source = InflightSource::Body {
                                            stream: saved_stream,
                                            mode: StreamMode::ErrorBody(status, headers, buf),
                                        };
                                    }
                                    StreamMode::Json(mut buf, metadata) => {
                                        buf.extend_from_slice(&bytes);
                                        if buf.len() > max_body_bytes {
                                            metrics.errors_total.inc();
                                            send_ws_error(
                                                downstream,
                                                StatusCode::PAYLOAD_TOO_LARGE,
                                                "response_too_large",
                                                "upstream response body too large",
                                            )
                                            .await?;
                                            finish_guard(&mut guard, "failed");
                                            return Ok(InflightExit::ToIdle);
                                        }
                                        source = InflightSource::Body {
                                            stream: saved_stream,
                                            mode: StreamMode::Json(buf, metadata),
                                        };
                                    }
                                    StreamMode::Sse(mut converter) => {
                                        match converter.push_chunk(&bytes) {
                                            Ok(events) => {
                                                let terminal_outcome = events
                                                    .iter()
                                                    .rev()
                                                    .find(|e| e.terminal)
                                                    .map(|e| logical_outcome_for_terminal(&e.value));
                                                for event in events {
                                                    downstream.send(WsMessage::Text(event.payload)).await?;
                                                }
                                                if let Some(outcome) = terminal_outcome {
                                                    finish_guard(&mut guard, outcome);
                                                    tail_deadline = Some(Instant::now() + Duration::from_secs(2));
                                                    source = InflightSource::Body {
                                                        stream: saved_stream,
                                                        mode: StreamMode::Draining { drained: 0 },
                                                    };
                                                } else {
                                                    source = InflightSource::Body {
                                                        stream: saved_stream,
                                                        mode: StreamMode::Sse(converter),
                                                    };
                                                }
                                            }
                                            Err(WsConnectionError::MessageTooLarge) => {
                                                metrics.errors_total.inc();
                                                let _ = send_close(downstream, 1009, "message too big").await;
                                                return Err(WsConnectionError::MessageTooLarge);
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
                                                finish_guard(&mut guard, "failed");
                                                return Ok(InflightExit::ToIdle);
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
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
