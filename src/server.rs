use std::future::Future;
use std::net::{IpAddr, SocketAddr};
use std::panic::AssertUnwindSafe;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};

use axum::body::Body;
use axum::extract::ws::WebSocketUpgrade;
use axum::extract::{ConnectInfo, FromRequestParts, Request, State};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use bytes::{Bytes, BytesMut};
use futures_util::{FutureExt, StreamExt};
use http::header::{CONTENT_TYPE, HeaderName, HeaderValue};
use http::{HeaderMap, StatusCode};
use http_body_util::BodyExt;
use serde_json::json;
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;
use tracing::Instrument;

use crate::classifier::{Classifier, ClassifierError, Outcome, ToolUseInfo, build_verdict};
use crate::config::Config;
use crate::guards;
use crate::guards::claude_safeguards::{self, ToolUseCollector};
use crate::metrics::Metrics;
use crate::pipeline::{self, RoutePlan};
use crate::protocol::{self, StreamDecoder, StreamEncoder};
use crate::proxy::{Proxy, filter_response_headers};
use crate::route::{Action, Face, RequestMeta, RouteMatcher, infer_face};
use crate::sse::{SseParser, encode_frame};
use crate::websocket::{AxumPeer, CreateProcessor, WsConnectionError};
use crate::websocket_http::run_http_connection;
use crate::websocket_native::{NativeConnect, connect_native, run_native_connection};
use crate::wire;

#[derive(Clone)]
struct AppState {
    config: Arc<Config>,
    matcher: Arc<RouteMatcher>,
    proxy: Arc<Proxy>,
    classifier: Arc<Classifier>,
    metrics: Arc<Metrics>,
    tracker: ConnectionTracker,
}

#[derive(Clone)]
pub struct ConnectionTracker {
    inner: Arc<TrackerInner>,
}

struct TrackerInner {
    shutdown_tx: watch::Sender<bool>,
    tasks: Mutex<Vec<JoinHandle<()>>>,
    active: AtomicUsize,
    notify: Notify,
}

struct TrackerGuard {
    inner: Arc<TrackerInner>,
}

impl Drop for TrackerGuard {
    fn drop(&mut self) {
        let remaining = self
            .inner
            .active
            .fetch_sub(1, Ordering::SeqCst)
            .saturating_sub(1);
        if remaining == 0 {
            self.inner.notify.notify_one();
        }
    }
}

impl ConnectionTracker {
    pub fn new() -> Self {
        let (shutdown_tx, _) = watch::channel(false);
        Self {
            inner: Arc::new(TrackerInner {
                shutdown_tx,
                tasks: Mutex::new(Vec::new()),
                active: AtomicUsize::new(0),
                notify: Notify::new(),
            }),
        }
    }

    pub fn shutdown_receiver(&self) -> watch::Receiver<bool> {
        self.inner.shutdown_tx.subscribe()
    }

    pub fn track<F>(&self, future: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.inner.active.fetch_add(1, Ordering::SeqCst);
        let guard = TrackerGuard {
            inner: Arc::clone(&self.inner),
        };
        let handle = tokio::spawn(async move {
            let _guard = guard;
            if !run_guarded_task(future).await {
                tracing::error!("websocket connection task panicked");
            }
        });
        let mut tasks = self
            .inner
            .tasks
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        tasks.retain(|task| !task.is_finished());
        tasks.push(handle);
    }

    pub fn close_all(&self) {
        self.inner.shutdown_tx.send_replace(true);
    }

    pub fn abort_all(&self) {
        let tasks: Vec<_> = {
            let mut tasks = self
                .inner
                .tasks
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            tasks.drain(..).collect()
        };
        for task in tasks {
            task.abort();
        }
    }

    pub async fn wait_empty(&self) {
        loop {
            if self.inner.active.load(Ordering::SeqCst) == 0 {
                return;
            }
            self.inner.notify.notified().await;
        }
    }
}

impl Default for ConnectionTracker {
    fn default() -> Self {
        Self::new()
    }
}

static WS_CONNECTION_SEQUENCE: AtomicUsize = AtomicUsize::new(1);

struct ClaudeGuardContext {
    classifier: String,
    classifier_context: Option<serde_json::Value>,
    request_body: serde_json::Value,
    auth_headers: HeaderMap,
    fail_closed: bool,
}

pub fn build_router(config: Config) -> Router {
    build_router_with_tracker(config, ConnectionTracker::new())
}

pub fn build_router_with_tracker(config: Config, tracker: ConnectionTracker) -> Router {
    let matcher = RouteMatcher::new(config.routes.clone());
    let proxy = Proxy::new(&config).expect("validated config must build a proxy client");
    let classifier = Classifier::new(&config).expect("validated config must build a classifier");
    let state = AppState {
        config: Arc::new(config),
        matcher: Arc::new(matcher),
        proxy: Arc::new(proxy),
        classifier: Arc::new(classifier),
        metrics: Arc::new(Metrics::new()),
        tracker,
    };

    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .fallback(proxy_handler)
        .with_state(state)
}

pub async fn run(config: Config) -> anyhow::Result<()> {
    let listen = config.server.listen;
    let shutdown_grace = config.server.shutdown_grace;
    let tracker = ConnectionTracker::new();
    let router = build_router_with_tracker(config, tracker.clone());
    let listener = tokio::net::TcpListener::bind(listen).await?;
    tracing::info!(%listen, "oxa-guard listening");
    let tracker_for_shutdown = tracker.clone();
    axum::serve(
        listener,
        router.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(async move {
        shutdown_signal().await;
        tracker_for_shutdown.close_all();
    })
    .await?;
    if tokio::time::timeout(shutdown_grace, tracker.wait_empty())
        .await
        .is_err()
    {
        tracker.abort_all();
    }
    Ok(())
}

fn is_websocket_upgrade(headers: &HeaderMap) -> bool {
    let upgrade = headers
        .get("upgrade")
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.eq_ignore_ascii_case("websocket"));
    let connection = headers
        .get_all("connection")
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .any(|token| token.trim().eq_ignore_ascii_case("upgrade"));
    upgrade && connection
}

fn websocket_connection_span(
    connection_id: usize,
    session_id: &str,
    client_ip: &str,
    path: &str,
    upstream: &str,
    transport: &'static str,
) -> tracing::Span {
    tracing::info_span!(
        "websocket_connection",
        connection_id,
        session_id = %session_id,
        client_ip = %client_ip,
        path = %path,
        upstream = %upstream,
        transport
    )
}

async fn handle_websocket_upgrade(state: AppState, req: Request) -> Response {
    state.metrics.requests_total.inc();
    let (mut parts, _body) = req.into_parts();
    let path = parts.uri.path().to_string();
    let query = parts.uri.query().map(str::to_string);
    let method = parts.method.clone();
    let headers = parts.headers.clone();
    let peer_ip = parts
        .extensions
        .get::<ConnectInfo<SocketAddr>>()
        .map(|connect_info| connect_info.0.ip());
    let client_ip = resolve_client_ip(&headers, peer_ip);
    let raw_session_id = claude_safeguards::extract_session_id(&headers, None);
    let session_id = log_session_id(
        raw_session_id.as_deref(),
        state.config.logging.session_id_prefix.as_deref(),
    );
    let connection_id = WS_CONNECTION_SEQUENCE.fetch_add(1, Ordering::Relaxed);
    let plan_path = match query.as_deref() {
        Some(query) if !query.is_empty() => format!("{path}?{query}"),
        _ => path.clone(),
    };
    let meta = RequestMeta {
        method: &method,
        path: &plan_path,
        headers: &headers,
        body: None,
    };
    let plan = match state.matcher.plan_websocket(&state.config.upstreams, &meta) {
        Ok(plan) => plan,
        Err(error) => {
            state.metrics.errors_total.inc();
            state
                .metrics
                .record_websocket_connection("none", "rejected");
            state.metrics.record_websocket_error("handshake");
            tracing::warn!(%error, path = %path, "websocket upgrade rejected");
            return error_response(StatusCode::UPGRADE_REQUIRED, "websocket route unavailable");
        }
    };
    let ws = match WebSocketUpgrade::from_request_parts(&mut parts, &()).await {
        Ok(ws) => ws,
        Err(rejection) => {
            state.metrics.errors_total.inc();
            state
                .metrics
                .record_websocket_connection("none", "rejected");
            state.metrics.record_websocket_error("handshake");
            return rejection.into_response();
        }
    };
    let max_body_bytes = state.config.server.max_body_bytes;
    let ws = ws
        .max_message_size(max_body_bytes)
        .max_frame_size(max_body_bytes);
    let upstream_name = plan.key.upstream.clone();
    let processor = CreateProcessor::new(
        state.config.clone(),
        state.matcher.clone(),
        plan.clone(),
        method,
        path.clone(),
        query,
        headers,
    );
    if plan.upstream.supports_websockets {
        match connect_native(&state.config.server, &plan, processor.headers()).await {
            Ok(NativeConnect::Upgraded(upstream)) => {
                let upstream = *upstream;
                let upstream_headers = upstream.response_headers().clone();
                let advertised_limit = upstream.max_message_bytes(max_body_bytes);
                let tracker = state.tracker.clone();
                let metrics = state.metrics.clone();
                let span = websocket_connection_span(
                    connection_id,
                    &session_id,
                    &client_ip,
                    &path,
                    &upstream_name,
                    "native_ws",
                );
                let mut response = ws.on_upgrade(move |socket| async move {
                    let peer = AxumPeer::new(socket);
                    let shutdown = tracker.shutdown_receiver();
                    let task_tracker = tracker.clone();
                    task_tracker.track(
                        async move {
                            tracing::info!("websocket connection started");
                            let result = run_ws_connection_guarded(
                                &metrics,
                                "native_ws",
                                run_native_connection(
                                    peer,
                                    upstream,
                                    processor,
                                    metrics.clone(),
                                    shutdown,
                                ),
                            )
                            .await;
                            log_connection_closed(&result);
                        }
                        .instrument(span),
                    );
                });
                for (name, value) in upstream_headers.iter() {
                    if name.as_str() != "content-length" {
                        response.headers_mut().insert(name.clone(), value.clone());
                    }
                }
                if let Ok(value) = HeaderValue::from_str(&advertised_limit.to_string()) {
                    response.headers_mut().insert(
                        HeaderName::from_static("x-codex-websocket-max-message-bytes"),
                        value,
                    );
                }
                response
            }
            Ok(NativeConnect::Fallback(_)) => {
                state
                    .metrics
                    .record_websocket_fallback("unsupported_status");
                let span = websocket_connection_span(
                    connection_id,
                    &session_id,
                    &client_ip,
                    &path,
                    &upstream_name,
                    "http_sse",
                );
                start_http_websocket(state, ws, processor, max_body_bytes, span)
            }
            Ok(NativeConnect::Reject(response)) => {
                state
                    .metrics
                    .record_websocket_connection("native_ws", "rejected");
                state.metrics.record_websocket_error("handshake");
                response
            }
            Err(error) => {
                state.metrics.errors_total.inc();
                state
                    .metrics
                    .record_websocket_connection("native_ws", "error");
                state.metrics.record_websocket_error("handshake");
                tracing::warn!(%error, "upstream websocket connection failed");
                error_response(
                    StatusCode::BAD_GATEWAY,
                    "upstream websocket connection failed",
                )
            }
        }
    } else {
        state.metrics.record_websocket_fallback("disabled");
        let span = websocket_connection_span(
            connection_id,
            &session_id,
            &client_ip,
            &path,
            &upstream_name,
            "http_sse",
        );
        start_http_websocket(state, ws, processor, max_body_bytes, span)
    }
}

fn start_http_websocket(
    state: AppState,
    ws: WebSocketUpgrade,
    processor: CreateProcessor,
    max_body_bytes: usize,
    span: tracing::Span,
) -> Response {
    let tracker = state.tracker.clone();
    let metrics = state.metrics.clone();
    let proxy = state.proxy.clone();
    let mut response = ws.on_upgrade(move |socket| async move {
        let peer = AxumPeer::new(socket);
        let shutdown = tracker.shutdown_receiver();
        let task_tracker = tracker.clone();
        task_tracker.track(
            async move {
                tracing::info!("websocket connection started");
                let result = run_ws_connection_guarded(
                    &metrics,
                    "http_sse",
                    run_http_connection(peer, processor, proxy, metrics.clone(), shutdown),
                )
                .await;
                log_connection_closed(&result);
            }
            .instrument(span),
        );
    });
    if let Ok(value) = HeaderValue::from_str(&max_body_bytes.to_string()) {
        response.headers_mut().insert(
            HeaderName::from_static("x-codex-websocket-max-message-bytes"),
            value,
        );
    }
    response
}

async fn healthz() -> impl IntoResponse {
    Json(json!({"status": "ok"}))
}

async fn readyz() -> impl IntoResponse {
    Json(json!({"status": "ok"}))
}

async fn metrics(State(state): State<AppState>) -> impl IntoResponse {
    (
        StatusCode::OK,
        [("content-type", "text/plain; version=0.0.4")],
        state.metrics.encode(),
    )
}

async fn proxy_handler(State(state): State<AppState>, req: Request) -> Response {
    let metrics = state.metrics.clone();
    catch_http_panic(&metrics, proxy_handler_inner(state, req)).await
}

async fn proxy_handler_inner(state: AppState, req: Request) -> Response {
    if is_websocket_upgrade(req.headers()) {
        return handle_websocket_upgrade(state, req).await;
    }
    state.metrics.requests_total.inc();

    let (mut parts, body) = req.into_parts();
    let path = parts.uri.path().to_string();

    let mut body = Some(body);
    let mut body_bytes: Option<Bytes> = None;
    let mut json_body = None;

    if state.matcher.needs_body() && is_llm_path(&path) {
        let taken = body.take().expect("body is present");
        match read_limited(taken, state.config.server.max_body_bytes).await {
            Ok(bytes) => {
                json_body = serde_json::from_slice(&bytes).ok();
                body_bytes = Some(bytes);
            }
            Err(ReadBodyError::TooLarge) => {
                state.metrics.errors_total.inc();
                return error_response(StatusCode::PAYLOAD_TOO_LARGE, "request body too large");
            }
            Err(ReadBodyError::Read(error)) => {
                state.metrics.errors_total.inc();
                return error_response(StatusCode::BAD_REQUEST, &error);
            }
        }
    }

    let meta = RequestMeta {
        method: &parts.method,
        path: &path,
        headers: &parts.headers,
        body: json_body.as_ref(),
    };
    let Some(route) = state.matcher.match_request(&meta) else {
        state.metrics.errors_total.inc();
        return error_response(StatusCode::NOT_FOUND, "no route matched");
    };
    let route = route.clone();

    let raw_session_id = claude_safeguards::extract_session_id(&parts.headers, json_body.as_ref());
    let session_id = log_session_id(
        raw_session_id.as_deref(),
        state.config.logging.session_id_prefix.as_deref(),
    );
    let peer_ip = parts
        .extensions
        .get::<ConnectInfo<SocketAddr>>()
        .map(|connect_info| connect_info.0.ip());
    let client_ip = resolve_client_ip(&parts.headers, peer_ip);
    // Use ERROR so the span stays enabled when the filter is set to warn/error
    // and request-scoped warnings still carry the session id.
    let request_span = tracing::error_span!(
        "request",
        session_id = %session_id,
        client_ip = %client_ip,
        route = %route.name,
        method = %parts.method,
        path = %path,
    );

    let started = std::time::Instant::now();
    let response = async move {
        if state.config.codex_catalog_inject
            && crate::models::is_codex_catalog_request(&parts.method, &path, &parts.uri, &parts.headers)
        {
            return crate::models::handle_codex_catalog(
                &state.config,
                &state.proxy,
                &state.metrics,
                &parts.headers,
                parts.uri.query(),
                &route,
            )
            .await;
        }

        let source_face = infer_face(&path);
        let mut original_model: Option<String> = None;
        let mut restore_response_model = false;
        let mut claude_guard: Option<ClaudeGuardContext> = None;

        if route.action == Action::Guard {
            let Some(face) = source_face else {
                state.metrics.errors_total.inc();
                return error_response(
                    StatusCode::BAD_REQUEST,
                    "guard requires a known protocol path",
                );
            };
            let Some(bytes) = body_bytes.as_ref() else {
                state.metrics.errors_total.inc();
                return error_response(
                    StatusCode::BAD_REQUEST,
                    "request body is required for guard",
                );
            };

            match route.guard.as_deref() {
                Some(guard_name @ ("dsh_review" | "codex_review")) => {
                    match guards::rewrite_review_request(&state.config.guards, guard_name, face, bytes) {
                        Ok(Some(rewrite)) => {
                            original_model = rewrite.original_model;
                            restore_response_model = rewrite.restore_response_model;
                            body_bytes = Some(Bytes::from(rewrite.body));
                        }
                        Ok(None) => {
                            state.metrics.errors_total.inc();
                            return error_response(StatusCode::BAD_GATEWAY, "unknown review guard");
                        }
                        Err(error) if error.is_passthrough() => {
                            tracing::warn!(%error, route = %route.name, guard = guard_name, "review rewrite failed; passing through");
                        }
                        Err(error) => {
                            state.metrics.errors_total.inc();
                            tracing::warn!(%error, route = %route.name, guard = guard_name, "review rewrite failed");
                            return error_response(StatusCode::BAD_GATEWAY, &error.to_string());
                        }
                    }
                }
                Some("claude_safeguards") => {
                    let Some(config) = state.config.guards.claude_safeguards.as_ref() else {
                        state.metrics.errors_total.inc();
                        return error_response(
                            StatusCode::BAD_GATEWAY,
                            "missing claude_safeguards config",
                        );
                    };
                    let request_bytes = bytes.clone();
                    match claude_safeguards::extract_safeguards(&request_bytes) {
                        Ok(Some(info)) => {
                            let Some(classifier_config) =
                                state.config.classifiers.get(&config.classifier)
                            else {
                                state.metrics.errors_total.inc();
                                return error_response(
                                    StatusCode::BAD_GATEWAY,
                                    "missing classifier config",
                                );
                            };
                            let Ok(request_body) =
                                serde_json::from_slice::<serde_json::Value>(&request_bytes)
                            else {
                                state.metrics.errors_total.inc();
                                return error_response(
                                    StatusCode::BAD_REQUEST,
                                    "invalid JSON request body",
                                );
                            };
                            claude_guard = Some(ClaudeGuardContext {
                                classifier: config.classifier.clone(),
                                classifier_context: info.classifier_context,
                                request_body,
                                auth_headers: parts.headers.clone(),
                                fail_closed: classifier_config.fail_closed,
                            });
                            if config.strip_safeguards {
                                match claude_safeguards::strip_safeguards(&request_bytes) {
                                    Ok(stripped) => body_bytes = Some(Bytes::from(stripped)),
                                    Err(error) => {
                                        state.metrics.errors_total.inc();
                                        tracing::warn!(%error, route = %route.name, "strip safeguards failed");
                                        return error_response(
                                            StatusCode::BAD_REQUEST,
                                            &error.to_string(),
                                        );
                                    }
                                }
                            }
                            if config.strip_beta_header {
                                claude_safeguards::strip_beta_header(&mut parts.headers);
                            }
                        }
                        Ok(None) => {
                            // Ordinary Messages request without safeguards: passthrough.
                        }
                        Err(error) => {
                            state.metrics.errors_total.inc();
                            tracing::warn!(%error, route = %route.name, "parse safeguards failed");
                            return error_response(StatusCode::BAD_REQUEST, &error.to_string());
                        }
                    }
                }
                _ => {
                    state.metrics.errors_total.inc();
                    return error_response(StatusCode::BAD_GATEWAY, "unknown guard");
                }
            }
        }

        let plan = source_face.map(|source| RoutePlan::new(&route, source));
        let cross_face = plan.as_ref().is_some_and(|plan| plan.source != plan.target);

        let mut outbound_body = body_bytes;
        if let Some(plan) = &plan
            && plan.needs_request_transform()
        {
            let Some(bytes) = outbound_body.as_ref() else {
                state.metrics.errors_total.inc();
                return error_response(
                    StatusCode::BAD_REQUEST,
                    "request body is required for protocol conversion",
                );
            };
            match pipeline::transform_request(plan, bytes) {
                Ok(transformed) => outbound_body = Some(Bytes::from(transformed)),
                Err(error) => {
                    state.metrics.errors_total.inc();
                    tracing::warn!(%error, route = %route.name, "request transform failed");
                    return error_response(StatusCode::BAD_GATEWAY, &error.to_string());
                }
            }
        }

        let req = if let Some(bytes) = outbound_body {
            Request::from_parts(parts, Body::from(bytes))
        } else {
            Request::from_parts(parts, body.expect("body is present"))
        };

        let response = if cross_face {
            let plan = plan.as_ref().expect("cross-face plan exists");
            let upstream = match state.proxy.forward_upstream(req, &route).await {
                Ok(response) => response,
                Err(error) => {
                    state.metrics.errors_total.inc();
                    tracing::warn!(%error, route = %route.name, "upstream request failed");
                    return error_response(StatusCode::BAD_GATEWAY, &error.to_string());
                }
            };
            convert_upstream_response(upstream, plan, state.metrics.clone()).await
        } else {
            match state.proxy.forward(req, &route).await {
                Ok(response) => response,
                Err(error) => {
                    state.metrics.errors_total.inc();
                    tracing::warn!(%error, route = %route.name, "upstream request failed");
                    return error_response(StatusCode::BAD_GATEWAY, &error.to_string());
                }
            }
        };

        let response = if restore_response_model
            && let (Some(model), Some(face)) = (original_model, source_face)
        {
            restore_response_model_stream(response, face, &model, state.metrics.clone()).await
        } else {
            response
        };

        if let Some(guard) = claude_guard {
            return apply_claude_guard(
                response,
                guard,
                state.classifier.clone(),
                state.metrics.clone(),
            )
            .await;
        }

        response
    }
    .instrument(request_span.clone())
    .await;

    tracing::info!(
        parent: &request_span,
        status = response.status().as_u16(),
        duration_ms = started.elapsed().as_millis() as u64,
        "request completed"
    );

    response
}

async fn run_ws_connection_guarded<F>(
    metrics: &Metrics,
    transport: &str,
    future: F,
) -> Result<(), WsConnectionError>
where
    F: Future<Output = Result<(), WsConnectionError>>,
{
    match AssertUnwindSafe(future).catch_unwind().await {
        Ok(result) => result,
        Err(_) => {
            metrics.errors_total.inc();
            metrics.record_websocket_connection(transport, "error");
            metrics.record_websocket_error("protocol");
            Err(WsConnectionError::Protocol(
                "websocket connection task panicked".to_string(),
            ))
        }
    }
}

async fn run_guarded_task<F>(future: F) -> bool
where
    F: Future<Output = ()>,
{
    AssertUnwindSafe(future).catch_unwind().await.is_ok()
}

async fn catch_http_panic<F>(metrics: &Metrics, future: F) -> Response
where
    F: Future<Output = Response>,
{
    match AssertUnwindSafe(future).catch_unwind().await {
        Ok(response) => response,
        Err(_) => {
            metrics.errors_total.inc();
            tracing::error!("HTTP request handler panicked");
            error_response(StatusCode::INTERNAL_SERVER_ERROR, "internal server error")
        }
    }
}

fn log_connection_closed(result: &Result<(), WsConnectionError>) {
    match result {
        Ok(()) => tracing::info!("websocket connection closed"),
        Err(error) => tracing::warn!(
            %error,
            reason = error.metric_reason(),
            "websocket connection closed with error"
        ),
    }
}

async fn apply_claude_guard(
    response: Response,
    guard: ClaudeGuardContext,
    classifier: Arc<Classifier>,
    metrics: Arc<Metrics>,
) -> Response {
    let (parts, body) = response.into_parts();
    if !parts.status.is_success() {
        return Response::from_parts(parts, body);
    }
    let content_type = parts
        .headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();

    if content_type.starts_with("text/event-stream") {
        let (sender, receiver) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(32);
        let mut stream = body.into_data_stream();
        tokio::spawn(
            async move {
                let mut parser = SseParser::new();
                let mut decoder = StreamDecoder::new(Face::AnthropicMessages);
                let mut collector = ToolUseCollector::new();
                let mut held: Vec<oxa_sse::Frame> = Vec::new();
                let mut already_has_results = false;

                let process_frame =
                    |frame: oxa_sse::Frame,
                     held: &mut Vec<oxa_sse::Frame>,
                     already_has_results: &mut bool,
                     decoder: &mut StreamDecoder,
                     collector: &mut ToolUseCollector| {
                        let event_name = sse_event_name(&frame);
                        if !frame.data.is_empty()
                            && let Ok(text) = std::str::from_utf8(&frame.data)
                        {
                            match decoder.feed_json(text) {
                                Ok(events) => {
                                    for event in events {
                                        collector.feed(&event);
                                    }
                                }
                                Err(error) => {
                                    tracing::warn!(%error, "claude stream decode failed");
                                }
                            }
                        }
                        if event_name == "message_delta" || event_name == "message_stop" {
                            if event_name == "message_delta"
                                && claude_safeguards::delta_has_safeguard_results(&frame.data)
                            {
                                *already_has_results = true;
                            }
                            held.push(frame);
                            return None;
                        }
                        Some(encode_frame(&frame))
                    };

                while let Some(chunk) = stream.next().await {
                    match chunk {
                        Ok(bytes) => {
                            for frame in parser.push(&bytes) {
                                if let Some(encoded) = process_frame(
                                    frame,
                                    &mut held,
                                    &mut already_has_results,
                                    &mut decoder,
                                    &mut collector,
                                ) && sender.send(Ok(Bytes::from(encoded))).await.is_err()
                                {
                                    return;
                                }
                            }
                        }
                        Err(error) => {
                            metrics.errors_total.inc();
                            let _ = sender
                                .send(Err(std::io::Error::other(error.to_string())))
                                .await;
                            return;
                        }
                    }
                }

                if let Some(frame) = parser.finish()
                    && let Some(encoded) = process_frame(
                        frame,
                        &mut held,
                        &mut already_has_results,
                        &mut decoder,
                        &mut collector,
                    )
                    && sender.send(Ok(Bytes::from(encoded))).await.is_err()
                {
                    return;
                }

                if let Ok(events) = decoder.flush() {
                    for event in events {
                        collector.feed(&event);
                    }
                }
                let tool_uses = collector.finish();
                let delta_index = held
                    .iter()
                    .rposition(|frame| sse_event_name(frame) == "message_delta");

                if tool_uses.is_empty() || already_has_results || delta_index.is_none() {
                    for frame in held {
                        if sender
                            .send(Ok(Bytes::from(encode_frame(&frame))))
                            .await
                            .is_err()
                        {
                            return;
                        }
                    }
                    return;
                }

                let outcomes = classify_tools(&classifier, &guard, &tool_uses).await;
                let verdict = verdict_from_outcomes(&tool_uses, outcomes, guard.fail_closed);
                let delta_index = delta_index.expect("delta index exists");
                for (index, frame) in held.into_iter().enumerate() {
                    let frame = if index == delta_index {
                        match claude_safeguards::inject_stream_delta(&frame.data, &verdict) {
                            Ok(data) => oxa_sse::Frame::new(frame.event.clone(), data),
                            Err(error) => {
                                tracing::warn!(%error, "inject safeguard_results failed");
                                frame
                            }
                        }
                    } else {
                        frame
                    };
                    if sender
                        .send(Ok(Bytes::from(encode_frame(&frame))))
                        .await
                        .is_err()
                    {
                        return;
                    }
                }
            }
            .instrument(tracing::Span::current()),
        );
        let mut response = Response::new(Body::from_stream(ReceiverStream::new(receiver)));
        *response.status_mut() = parts.status;
        *response.headers_mut() = parts.headers;
        response.headers_mut().remove("content-length");
        return response;
    }

    if !content_type.starts_with("application/json") {
        return Response::from_parts(parts, body);
    }

    let bytes = match body.collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(error) => {
            metrics.errors_total.inc();
            return error_response(StatusCode::BAD_GATEWAY, &error.to_string());
        }
    };
    if claude_safeguards::has_safeguard_results(&bytes) {
        return response_with_body(parts.status, parts.headers, Body::from(bytes));
    }
    let response_ir = match protocol::decode_response(Face::AnthropicMessages, &bytes) {
        Ok(response) => response,
        Err(error) => {
            tracing::warn!(%error, "claude response decode failed; passing through");
            return response_with_body(parts.status, parts.headers, Body::from(bytes));
        }
    };
    let tool_uses = claude_safeguards::collect_tool_uses_from_response(&response_ir);
    if tool_uses.is_empty() {
        return response_with_body(parts.status, parts.headers, Body::from(bytes));
    }

    let outcomes = classify_tools(&classifier, &guard, &tool_uses).await;
    let verdict = verdict_from_outcomes(&tool_uses, outcomes, guard.fail_closed);
    match claude_safeguards::inject_non_stream(&bytes, &verdict) {
        Ok(patched) => {
            let mut headers = parts.headers;
            headers.remove("content-length");
            response_with_body(parts.status, headers, Body::from(patched))
        }
        Err(error) => {
            metrics.errors_total.inc();
            tracing::warn!(%error, "inject safeguard_results failed");
            error_response(StatusCode::BAD_GATEWAY, &error.to_string())
        }
    }
}

async fn classify_tools(
    classifier: &Classifier,
    guard: &ClaudeGuardContext,
    tool_uses: &[ToolUseInfo],
) -> Result<std::collections::BTreeMap<String, Outcome>, ClassifierError> {
    classifier
        .classify(
            &guard.classifier,
            guard.classifier_context.as_ref(),
            &guard.request_body,
            tool_uses,
            &guard.auth_headers,
        )
        .await
}

fn verdict_from_outcomes(
    tool_uses: &[ToolUseInfo],
    outcomes: Result<std::collections::BTreeMap<String, Outcome>, ClassifierError>,
    fail_closed: bool,
) -> serde_json::Value {
    match outcomes {
        Ok(outcomes) => build_verdict(tool_uses, &outcomes, fail_closed, None),
        Err(error) => {
            tracing::warn!(%error, "classifier failed");
            let reason = match error {
                ClassifierError::Timeout => "timeout",
                _ => "error",
            };
            build_verdict(
                tool_uses,
                &std::collections::BTreeMap::new(),
                fail_closed,
                Some(reason),
            )
        }
    }
}

fn sse_event_name(frame: &oxa_sse::Frame) -> String {
    if !frame.event.is_empty() {
        return frame.event.clone();
    }
    serde_json::from_slice::<serde_json::Value>(&frame.data)
        .ok()
        .and_then(|value| {
            value
                .get("type")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned)
        })
        .unwrap_or_default()
}

async fn restore_response_model_stream(
    response: Response,
    face: Face,
    model: &str,
    metrics: Arc<Metrics>,
) -> Response {
    let (parts, body) = response.into_parts();
    if !parts.status.is_success() {
        return Response::from_parts(parts, body);
    }
    let content_type = parts
        .headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();

    if content_type.starts_with("text/event-stream") {
        let model = model.to_string();
        let (sender, receiver) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(32);
        let mut stream = body.into_data_stream();
        tokio::spawn(
            async move {
                let mut parser = SseParser::new();
                while let Some(chunk) = stream.next().await {
                    match chunk {
                        Ok(bytes) => {
                            for frame in parser.push(&bytes) {
                                let frame = patch_sse_frame_model(frame, face, &model);
                                let encoded = encode_frame(&frame);
                                if sender.send(Ok(Bytes::from(encoded))).await.is_err() {
                                    return;
                                }
                            }
                        }
                        Err(error) => {
                            metrics.errors_total.inc();
                            let _ = sender
                                .send(Err(std::io::Error::other(error.to_string())))
                                .await;
                            return;
                        }
                    }
                }
                if let Some(frame) = parser.finish() {
                    let frame = patch_sse_frame_model(frame, face, &model);
                    let _ = sender.send(Ok(Bytes::from(encode_frame(&frame)))).await;
                }
            }
            .instrument(tracing::Span::current()),
        );
        let mut response = Response::new(Body::from_stream(ReceiverStream::new(receiver)));
        *response.status_mut() = parts.status;
        *response.headers_mut() = parts.headers;
        response.headers_mut().remove("content-length");
        return response;
    }

    if !content_type.starts_with("application/json") {
        return Response::from_parts(parts, body);
    }

    let bytes = match body.collect().await {
        Ok(collected) => collected.to_bytes(),
        Err(error) => {
            metrics.errors_total.inc();
            return error_response(StatusCode::BAD_GATEWAY, &error.to_string());
        }
    };
    match wire::patch_response_model(&bytes, model) {
        Ok(patched) => {
            let mut response = Response::new(Body::from(patched));
            *response.status_mut() = parts.status;
            *response.headers_mut() = parts.headers;
            response.headers_mut().remove("content-length");
            response
        }
        Err(error) => {
            metrics.errors_total.inc();
            error_response(StatusCode::BAD_GATEWAY, &error.to_string())
        }
    }
}

fn patch_sse_frame_model(mut frame: oxa_sse::Frame, face: Face, model: &str) -> oxa_sse::Frame {
    if let Ok(mut value) = serde_json::from_slice::<serde_json::Value>(&frame.data) {
        wire::patch_response_model_in_value(face, &mut value, model);
        if let Ok(data) = serde_json::to_vec(&value) {
            frame.data = data;
        }
    }
    frame
}

async fn convert_upstream_response(
    upstream: reqwest::Response,
    plan: &RoutePlan<'_>,
    metrics: Arc<Metrics>,
) -> Response {
    let status = upstream.status();
    let headers = filter_response_headers(upstream.headers());
    if !status.is_success() {
        return response_with_body(status, headers, Body::from_stream(upstream.bytes_stream()));
    }

    let content_type = headers
        .get(CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("");
    if content_type.starts_with("text/event-stream") {
        return convert_stream_response(
            upstream,
            status,
            headers,
            plan.source,
            plan.target,
            metrics,
        );
    }

    let bytes = match upstream.bytes().await {
        Ok(bytes) => bytes,
        Err(error) => {
            metrics.errors_total.inc();
            return error_response(StatusCode::BAD_GATEWAY, &error.to_string());
        }
    };
    match pipeline::transform_response(plan, &bytes) {
        Ok(transformed) => {
            let mut headers = headers;
            headers.remove("content-length");
            response_with_body(status, headers, Body::from(transformed))
        }
        Err(error) => {
            metrics.errors_total.inc();
            tracing::warn!(%error, route = %plan.route.name, "response transform failed");
            error_response(StatusCode::BAD_GATEWAY, &error.to_string())
        }
    }
}

fn convert_stream_response(
    upstream: reqwest::Response,
    status: StatusCode,
    headers: HeaderMap,
    source: Face,
    target: Face,
    metrics: Arc<Metrics>,
) -> Response {
    let (sender, receiver) = tokio::sync::mpsc::channel::<Result<Bytes, std::io::Error>>(32);
    let mut stream = upstream.bytes_stream();

    tokio::spawn(
        async move {
            let mut decoder = StreamDecoder::new(target);
            let mut encoder = StreamEncoder::new(source);
            let mut parser = SseParser::new();

            while let Some(chunk) = stream.next().await {
                match chunk {
                    Ok(bytes) => {
                        for frame in parser.push(&bytes) {
                            if let Err(error) =
                                process_sse_frame(frame, &mut decoder, &mut encoder, &sender).await
                            {
                                metrics.errors_total.inc();
                                tracing::warn!(%error, "stream conversion failed");
                                let _ = sender.send(Err(std::io::Error::other(error))).await;
                                return;
                            }
                        }
                    }
                    Err(error) => {
                        metrics.errors_total.inc();
                        let _ = sender
                            .send(Err(std::io::Error::other(error.to_string())))
                            .await;
                        return;
                    }
                }
            }

            if let Some(frame) = parser.finish()
                && let Err(error) =
                    process_sse_frame(frame, &mut decoder, &mut encoder, &sender).await
            {
                metrics.errors_total.inc();
                let _ = sender.send(Err(std::io::Error::other(error))).await;
                return;
            }

            match decoder.flush() {
                Ok(events) => {
                    for event in events {
                        if let Err(error) = emit_event(&event, &mut encoder, &sender).await {
                            metrics.errors_total.inc();
                            let _ = sender.send(Err(std::io::Error::other(error))).await;
                            return;
                        }
                    }
                }
                Err(error) => {
                    metrics.errors_total.inc();
                    let _ = sender
                        .send(Err(std::io::Error::other(error.to_string())))
                        .await;
                    return;
                }
            }

            if source == Face::OpenAiChatCompletions {
                let _ = sender
                    .send(Ok(Bytes::from_static(b"data: [DONE]\n\n")))
                    .await;
            }
        }
        .instrument(tracing::Span::current()),
    );

    let mut response = Response::new(Body::from_stream(ReceiverStream::new(receiver)));
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response.headers_mut().remove("content-length");
    response
}

async fn process_sse_frame(
    frame: oxa_sse::Frame,
    decoder: &mut StreamDecoder,
    encoder: &mut StreamEncoder,
    sender: &tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>,
) -> Result<(), String> {
    if frame.data.is_empty() {
        return Ok(());
    }
    let text = std::str::from_utf8(&frame.data).map_err(|error| error.to_string())?;
    if text == "[DONE]" {
        return Ok(());
    }
    let events = decoder.feed_json(text).map_err(|error| error.to_string())?;
    for event in events {
        emit_event(&event, encoder, sender).await?;
    }
    Ok(())
}

async fn emit_event(
    event: &oxa_ir::Event,
    encoder: &mut StreamEncoder,
    sender: &tokio::sync::mpsc::Sender<Result<Bytes, std::io::Error>>,
) -> Result<(), String> {
    let frames = encoder.apply(event).map_err(|error| error.to_string())?;
    for frame in frames {
        sender
            .send(Ok(Bytes::from(encode_frame(&frame))))
            .await
            .map_err(|error| error.to_string())?;
    }
    Ok(())
}

fn response_with_body(status: StatusCode, headers: HeaderMap, body: Body) -> Response {
    let mut response = Response::new(body);
    *response.status_mut() = status;
    *response.headers_mut() = headers;
    response
}

fn log_session_id(raw: Option<&str>, prefix: Option<&str>) -> String {
    match raw {
        Some(id) => match prefix {
            Some(prefix) if !prefix.is_empty() => format!("{prefix}{id}"),
            _ => id.to_string(),
        },
        None => "-".to_string(),
    }
}

fn resolve_client_ip(headers: &HeaderMap, peer_ip: Option<IpAddr>) -> String {
    let forwarded_for = headers
        .get("x-forwarded-for")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.split(',').next())
        .map(str::trim)
        .and_then(|token| token.parse::<IpAddr>().ok());
    let real_ip = || {
        headers
            .get("x-real-ip")
            .and_then(|value| value.to_str().ok())
            .map(str::trim)
            .and_then(|value| value.parse::<IpAddr>().ok())
    };
    forwarded_for
        .or_else(real_ip)
        .or(peer_ip)
        .map(|ip| match ip {
            IpAddr::V6(v6) => v6.to_canonical(),
            v4 => v4,
        })
        .map(|ip| ip.to_string())
        .unwrap_or_else(|| "-".to_string())
}

fn is_llm_path(path: &str) -> bool {
    matches!(
        path,
        "/v1/messages" | "/v1/responses" | "/v1/chat/completions"
    )
}

enum ReadBodyError {
    TooLarge,
    Read(String),
}

async fn read_limited(mut body: Body, limit: usize) -> Result<Bytes, ReadBodyError> {
    let mut output = BytesMut::new();
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|error| ReadBodyError::Read(error.to_string()))?;
        if let Some(data) = frame.data_ref() {
            if output.len() + data.len() > limit {
                return Err(ReadBodyError::TooLarge);
            }
            output.extend_from_slice(data);
        }
    }
    Ok(output.freeze())
}

pub(crate) fn error_response(status: StatusCode, message: &str) -> Response {
    (
        status,
        Json(json!({
            "error": {
                "type": "oxa_guard_error",
                "message": message
            }
        })),
    )
        .into_response()
}

#[cfg(unix)]
async fn shutdown_signal() {
    use tokio::signal::unix::{SignalKind, signal};

    let mut terminate = signal(SignalKind::terminate()).expect("install SIGTERM handler");
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {},
        _ = terminate.recv() => {},
    }
}

#[cfg(not(unix))]
async fn shutdown_signal() {
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_ip_normalizes_ipv4_mapped_ipv6() {
        let headers = HeaderMap::new();
        let mapped: IpAddr = "::ffff:127.0.0.1".parse().unwrap();
        assert_eq!(resolve_client_ip(&headers, Some(mapped)), "127.0.0.1");

        let mut headers = HeaderMap::new();
        headers.insert("x-forwarded-for", "::ffff:203.0.113.7".parse().unwrap());
        assert_eq!(resolve_client_ip(&headers, None), "203.0.113.7");

        headers.insert("x-forwarded-for", "2001:db8::1".parse().unwrap());
        assert_eq!(resolve_client_ip(&headers, None), "2001:db8::1");
    }
}

#[cfg(test)]
mod connection_panic_tests {
    use super::*;
    use crate::websocket::WsConnectionError;
    use std::io;
    use std::sync::{Arc, Mutex as StdMutex};
    use std::time::Duration;
    use tracing_subscriber::fmt::MakeWriter;

    #[derive(Clone, Default)]
    struct MemWriter(Arc<StdMutex<Vec<u8>>>);

    struct MemGuard(Arc<StdMutex<Vec<u8>>>);

    impl io::Write for MemGuard {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    impl<'a> MakeWriter<'a> for MemWriter {
        type Writer = MemGuard;
        fn make_writer(&'a self) -> Self::Writer {
            MemGuard(self.0.clone())
        }
    }

    #[tokio::test]
    async fn guarded_task_and_http_panic_are_contained() {
        assert!(run_guarded_task(async {}).await);
        assert!(
            !run_guarded_task(async {
                panic!("simulated ws task panic");
            })
            .await
        );

        let metrics = Arc::new(Metrics::new());
        let response = catch_http_panic(&metrics, async {
            panic!("simulated http panic secret-payload-text");
        })
        .await;
        assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(
            metrics.errors_total.get(),
            1,
            "errors_total must increment on caught panic"
        );
    }

    #[test]
    fn connection_close_logging_reports_error_without_close_reason() {
        let writer = MemWriter::default();
        let buf = writer.0.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_writer(writer)
            .with_ansi(false)
            .without_time()
            .finish();
        let _guard = tracing::subscriber::set_default(subscriber);

        log_connection_closed(&Ok(()));
        let text = String::from_utf8(buf.lock().unwrap().clone()).unwrap();
        assert!(text.contains("websocket connection closed"), "{text}");

        let err: Result<(), WsConnectionError> =
            Err(WsConnectionError::Transport("upstream reset".to_string()));
        log_connection_closed(&err);
        let text = String::from_utf8(buf.lock().unwrap().clone()).unwrap();
        assert!(
            text.contains("websocket connection closed with error"),
            "{text}"
        );
        assert!(text.contains("upstream reset"), "{text}");
        assert!(
            !text.contains("secret"),
            "must not leak close reason: {text}"
        );
    }

    #[tokio::test]
    async fn tracker_track_contains_panicking_future() {
        let tracker = ConnectionTracker::new();
        tracker.track(async {
            panic!("panic inside tracked connection");
        });
        tokio::time::timeout(Duration::from_secs(2), tracker.wait_empty())
            .await
            .expect("tracker must reach empty even when a tracked future panics");
    }

    #[test]
    fn close_all_persists_shutdown_for_late_subscribers() {
        let tracker = ConnectionTracker::new();
        tracker.close_all();
        assert!(
            *tracker.shutdown_receiver().borrow(),
            "late subscriber must see shutdown=true"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn abort_before_first_poll_releases_tracker_active() {
        for poll_first in [false, true] {
            let tracker = ConnectionTracker::new();
            tracker.track(std::future::pending::<()>());
            if poll_first {
                tokio::task::yield_now().await;
            }
            tracker.abort_all();
            tokio::time::timeout(Duration::from_secs(1), tracker.wait_empty())
                .await
                .unwrap_or_else(|_| panic!("wait_empty timed out (poll_first={poll_first})"));
        }
    }

    #[tokio::test]
    async fn ws_connection_panic_records_error_metrics_and_ended_log() {
        let metrics = Metrics::new();
        let result = run_ws_connection_guarded(&metrics, "native_ws", async {
            panic!("payload-marker-should-be-captured");
            #[allow(unreachable_code)]
            Ok(())
        })
        .await;
        assert!(matches!(result, Err(WsConnectionError::Protocol(_))));
        let text = metrics.encode();
        assert!(
            text.contains(
                "oxa_guard_websocket_connections_total{transport=\"native_ws\",outcome=\"error\"} 1"
            ),
            "{text}"
        );
        assert!(
            text.contains("oxa_guard_websocket_errors_total{reason=\"protocol\"} 1"),
            "{text}"
        );
        assert_eq!(metrics.errors_total.get(), 1);
    }
}
