use std::fmt;

use axum::body::Body;
use bytes::Bytes;
use futures_util::{SinkExt, StreamExt};
use http::{HeaderMap, StatusCode};
use serde_json::Value;
use tokio::net::TcpStream;
use tokio::sync::watch;
use tokio::time::{Instant, sleep_until};
use tokio_tungstenite::tungstenite::Error as WsError;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async_with_config};

use crate::config::{RouteConfig, ServerConfig};
use crate::metrics::Metrics;
use crate::proxy::{apply_upstream_auth, filter_request_headers, filter_response_headers};
use crate::route::WsHandshakePlan;
use crate::websocket::{
    ClientData, CreateProcessor, ResponseRewrite, WsClose, WsConnectionError, WsMessage, WsPeer,
    finish_websocket_request, is_terminal_event, patch_response_event, websocket_request_span,
};

const MAX_MESSAGE_BYTES_HEADER: &str = "x-codex-websocket-max-message-bytes";
const WS_CLIENT_HEADERS: [&str; 4] = [
    "sec-websocket-key",
    "sec-websocket-version",
    "sec-websocket-extensions",
    "sec-websocket-protocol",
];
const WS_RESPONSE_HEADERS: [&str; 3] = [
    "sec-websocket-accept",
    "sec-websocket-extensions",
    "sec-websocket-protocol",
];

pub struct NativeUpstream {
    pub(crate) socket: WebSocketStream<MaybeTlsStream<TcpStream>>,
    headers: HeaderMap,
}

impl fmt::Debug for NativeUpstream {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("NativeUpstream")
            .field("headers", &self.headers)
            .finish_non_exhaustive()
    }
}

impl NativeUpstream {
    pub fn response_headers(&self) -> &HeaderMap {
        &self.headers
    }

    pub fn max_message_bytes(&self, gateway_limit: usize) -> usize {
        self.headers
            .get(MAX_MESSAGE_BYTES_HEADER)
            .and_then(|value| value.to_str().ok())
            .and_then(|value| value.trim().parse::<usize>().ok())
            .filter(|limit| *limit > 0)
            .map(|limit| limit.min(gateway_limit))
            .unwrap_or(gateway_limit)
    }
}

impl WsPeer for NativeUpstream {
    async fn recv(&mut self) -> Result<Option<WsMessage>, WsConnectionError> {
        loop {
            match self.socket.next().await {
                Some(Ok(Message::Text(text))) => {
                    return Ok(Some(WsMessage::Text(Bytes::copy_from_slice(
                        text.as_str().as_bytes(),
                    ))));
                }
                Some(Ok(Message::Binary(payload))) => {
                    return Ok(Some(WsMessage::Binary(payload)));
                }
                Some(Ok(Message::Ping(payload))) => {
                    return Ok(Some(WsMessage::Ping(payload)));
                }
                Some(Ok(Message::Pong(payload))) => {
                    return Ok(Some(WsMessage::Pong(payload)));
                }
                Some(Ok(Message::Close(frame))) => {
                    return Ok(Some(WsMessage::Close(frame.map(|frame| WsClose {
                        code: frame.code.into(),
                        reason: frame.reason.to_string(),
                    }))));
                }
                Some(Ok(Message::Frame(_))) => continue,
                Some(Err(
                    WsError::ConnectionClosed
                    | WsError::AlreadyClosed
                    | WsError::Protocol(
                        tokio_tungstenite::tungstenite::error::ProtocolError::ResetWithoutClosingHandshake,
                    ),
                ))
                | None => return Ok(None),
                Some(Err(error)) => return Err(map_ws_error(error)),
            }
        }
    }

    async fn send(&mut self, message: WsMessage) -> Result<(), WsConnectionError> {
        let message = match message {
            WsMessage::Text(bytes) => {
                let text = String::from_utf8(bytes.to_vec()).map_err(|_| {
                    WsConnectionError::Protocol("invalid UTF-8 websocket text".to_string())
                })?;
                Message::Text(text.into())
            }
            WsMessage::Binary(bytes) => Message::Binary(bytes),
            WsMessage::Ping(bytes) => Message::Ping(bytes),
            WsMessage::Pong(bytes) => Message::Pong(bytes),
            WsMessage::Close(close) => Message::Close(close.map(|close| CloseFrame {
                code: close.code.into(),
                reason: close.reason.into(),
            })),
        };
        self.socket.send(message).await.map_err(map_ws_error)
    }
}

enum NativeState {
    Idle,
    Streaming { response: ResponseRewrite },
}

struct ActiveNativeRequest {
    route: RouteConfig,
    span: tracing::Span,
    started: std::time::Instant,
}

pub async fn run_native_connection<D: WsPeer, U: WsPeer>(
    downstream: D,
    upstream: U,
    processor: CreateProcessor,
    metrics: std::sync::Arc<Metrics>,
    shutdown: watch::Receiver<bool>,
) -> Result<(), WsConnectionError> {
    let active_guard = metrics.websocket_active_connection_guard("native_ws");
    let result = run_native_connection_inner(
        downstream,
        upstream,
        processor,
        std::sync::Arc::clone(&metrics),
        shutdown,
    )
    .await;
    match &result {
        Ok(()) => metrics.record_websocket_connection("native_ws", "ok"),
        Err(error) => {
            metrics.record_websocket_connection("native_ws", "error");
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

async fn run_native_connection_inner<D: WsPeer, U: WsPeer>(
    mut downstream: D,
    mut upstream: U,
    processor: CreateProcessor,
    metrics: std::sync::Arc<Metrics>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<(), WsConnectionError> {
    if *shutdown.borrow() {
        close_both(&mut downstream, &mut upstream, 1001, "shutdown").await;
        return Ok(());
    }
    let max_message_bytes = processor.config().server.max_body_bytes;
    let idle_timeout = processor.config().server.stream_idle_timeout;
    let mut state = NativeState::Idle;
    let mut stream_deadline: Option<Instant> = None;
    let mut active_request: Option<ActiveNativeRequest> = None;

    loop {
        let deadline = stream_deadline;
        let timeout = async move {
            match deadline {
                Some(deadline) => sleep_until(deadline).await,
                None => std::future::pending::<()>().await,
            }
        };
        tokio::pin!(timeout);

        tokio::select! {
            biased;
            changed = shutdown.changed() => {
                if changed.is_err() || *shutdown.borrow() {
                    close_both(&mut downstream, &mut upstream, 1001, "shutdown").await;
                    return Ok(());
                }
            }
            _ = &mut timeout => {
                metrics.errors_total.inc();
                close_both(&mut downstream, &mut upstream, 1001, "idle timeout").await;
                return Err(WsConnectionError::Protocol(
                    "websocket stream idle timeout".to_string(),
                ));
            }
            client_message = downstream.recv() => {
                let message = match client_message {
                    Ok(Some(message)) => message,
                    Ok(None) => {
                        let _ = upstream.send(WsMessage::Close(None)).await;
                        return Ok(());
                    }
                    Err(error) => {
                        metrics.errors_total.inc();
                        let _ = upstream.send(WsMessage::Close(Some(WsClose {
                            code: 1011,
                            reason: String::new(),
                        }))).await;
                        return Err(error);
                    }
                };
                match message {
                    WsMessage::Text(raw) => {
                        if raw.len() > max_message_bytes {
                            metrics.errors_total.inc();
                            close_both(&mut downstream, &mut upstream, 1009, "message too big").await;
                            return Err(WsConnectionError::Protocol(
                                "websocket message too large".to_string(),
                            ));
                        }
                        match processor.process(raw.clone()) {
                            Err(error) => {
                                metrics.errors_total.inc();
                                let value = error.to_wrapped_error();
                                let bytes = serde_json::to_vec(&value).map_err(|_| {
                                    WsConnectionError::Protocol(
                                        "failed to encode wrapped error".to_string(),
                                    )
                                })?;
                                downstream.send(WsMessage::Text(Bytes::from(bytes))).await?;
                            }
                            Ok(ClientData::Interrupt { raw, .. }) => {
                                upstream.send(WsMessage::Text(raw)).await?;
                            }
                            Ok(ClientData::Create(create)) => {
                                if matches!(state, NativeState::Streaming { .. }) {
                                    metrics.errors_total.inc();
                                    close_both(&mut downstream, &mut upstream, 1008, "pipelined create").await;
                                    return Err(WsConnectionError::Protocol(
                                        "concurrent response.create on one websocket".to_string(),
                                    ));
                                }
                                let response = create.response.clone();
                                let route = create.route.clone();
                                let request_span = websocket_request_span("native_ws", &route);
                                let request_started = std::time::Instant::now();
                                upstream.send(WsMessage::Text(create.raw.clone())).await?;
                                metrics.requests_total.inc();
                                active_request = Some(ActiveNativeRequest {
                                    route,
                                    span: request_span,
                                    started: request_started,
                                });
                                state = NativeState::Streaming { response };
                                stream_deadline = Some(Instant::now() + idle_timeout);
                            }
                        }
                    }
                    WsMessage::Binary(_) => {
                        metrics.errors_total.inc();
                        close_both(&mut downstream, &mut upstream, 1003, "binary unsupported").await;
                        return Err(WsConnectionError::Protocol(
                            "binary websocket message unsupported".to_string(),
                        ));
                    }
                    WsMessage::Ping(payload) => {
                        upstream.send(WsMessage::Ping(payload)).await?;
                    }
                    WsMessage::Pong(payload) => {
                        upstream.send(WsMessage::Pong(payload)).await?;
                    }
                    WsMessage::Close(close) => {
                        let _ = upstream.send(WsMessage::Close(close)).await;
                        return Ok(());
                    }
                }
            }
            upstream_message = upstream.recv() => {
                let message = match upstream_message {
                    Ok(Some(message)) => message,
                    Ok(None) => {
                        let _ = downstream.send(WsMessage::Close(Some(WsClose {
                            code: 1011,
                            reason: "upstream closed".to_string(),
                        }))).await;
                        return Ok(());
                    }
                    Err(error) => {
                        metrics.errors_total.inc();
                        let _ = downstream.send(WsMessage::Close(Some(WsClose {
                            code: 1011,
                            reason: "upstream error".to_string(),
                        }))).await;
                        return Err(error);
                    }
                };
                match message {
                    WsMessage::Text(raw) => {
                        if raw.len() > max_message_bytes {
                            metrics.errors_total.inc();
                            close_both(&mut downstream, &mut upstream, 1009, "message too big").await;
                            return Err(WsConnectionError::Protocol(
                                "websocket message too large".to_string(),
                            ));
                        }
                        let value: Value = match serde_json::from_slice(&raw) {
                            Ok(value) => value,
                            Err(_) => {
                                metrics.errors_total.inc();
                                close_both(&mut downstream, &mut upstream, 1002, "invalid json").await;
                                return Err(WsConnectionError::Protocol(
                                    "invalid upstream websocket JSON".to_string(),
                                ));
                            }
                        };
                        let terminal = is_terminal_event(&value);
                        let outgoing = match &state {
                            NativeState::Streaming { response } => {
                                patch_response_event(&raw, response).unwrap_or_else(|| raw.clone())
                            }
                            NativeState::Idle => raw.clone(),
                        };
                        downstream.send(WsMessage::Text(outgoing)).await?;
                        if matches!(state, NativeState::Streaming { .. }) {
                            stream_deadline = Some(Instant::now() + idle_timeout);
                            if terminal {
                                if let Some(active) = active_request.take() {
                                    finish_websocket_request(
                                        &metrics,
                                        "native_ws",
                                        &active.route,
                                        &active.span,
                                        active.started,
                                    );
                                }
                                state = NativeState::Idle;
                                stream_deadline = None;
                            }
                        }
                    }
                    WsMessage::Binary(_) => {
                        metrics.errors_total.inc();
                        close_both(&mut downstream, &mut upstream, 1003, "binary unsupported").await;
                        return Err(WsConnectionError::Protocol(
                            "binary websocket message unsupported".to_string(),
                        ));
                    }
                    WsMessage::Ping(payload) => {
                        downstream.send(WsMessage::Ping(payload)).await?;
                    }
                    WsMessage::Pong(payload) => {
                        downstream.send(WsMessage::Pong(payload)).await?;
                    }
                    WsMessage::Close(close) => {
                        let _ = downstream.send(WsMessage::Close(close)).await;
                        return Ok(());
                    }
                }
            }
        }
    }
}

async fn close_both<D: WsPeer, U: WsPeer>(
    downstream: &mut D,
    upstream: &mut U,
    code: u16,
    reason: &str,
) {
    let close = WsMessage::Close(Some(WsClose {
        code,
        reason: reason.to_string(),
    }));
    let _ = downstream.send(close.clone()).await;
    let _ = upstream.send(close).await;
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpFallbackReason {
    UnsupportedStatus(StatusCode),
}

#[derive(Debug)]
pub enum NativeConnect {
    Upgraded(Box<NativeUpstream>),
    Fallback(HttpFallbackReason),
    Reject(axum::response::Response),
}

#[allow(deprecated)]
pub async fn connect_native(
    config: &ServerConfig,
    plan: &WsHandshakePlan,
    client_headers: &HeaderMap,
) -> Result<NativeConnect, WsConnectionError> {
    let _ = rustls::crypto::ring::default_provider().install_default();
    let url = websocket_url(plan)?;
    let mut headers = filter_request_headers(client_headers);
    for name in WS_CLIENT_HEADERS {
        headers.remove(name);
    }
    apply_upstream_auth(&mut headers, &plan.upstream);
    let mut request = url
        .as_str()
        .into_client_request()
        .map_err(|_| WsConnectionError::Transport("invalid websocket URL".to_string()))?;
    for (name, value) in &headers {
        request.headers_mut().insert(name.clone(), value.clone());
    }

    let websocket_config = WebSocketConfig::default()
        .max_message_size(Some(config.max_body_bytes))
        .max_frame_size(Some(config.max_body_bytes));
    let result = tokio::time::timeout(
        config.upstream_connect_timeout,
        connect_async_with_config(request, Some(websocket_config), false),
    )
    .await
    .map_err(|_| WsConnectionError::Transport("websocket connect timed out".to_string()))?;
    match result {
        Ok((socket, response)) => {
            let headers = end_to_end_response_headers(response.headers());
            Ok(NativeConnect::Upgraded(Box::new(NativeUpstream {
                socket,
                headers,
            })))
        }
        Err(WsError::Http(response)) => {
            let status = response.status();
            if matches!(
                status,
                StatusCode::UPGRADE_REQUIRED
                    | StatusCode::NOT_FOUND
                    | StatusCode::METHOD_NOT_ALLOWED
                    | StatusCode::NOT_IMPLEMENTED
            ) {
                return Ok(NativeConnect::Fallback(
                    HttpFallbackReason::UnsupportedStatus(status),
                ));
            }
            let (parts, body) = (*response).into_parts();
            let mut headers = filter_response_headers(&parts.headers);
            headers.remove("content-length");
            let mut rejection = axum::response::Response::new(Body::from(body.unwrap_or_default()));
            *rejection.status_mut() = parts.status;
            *rejection.headers_mut() = headers;
            Ok(NativeConnect::Reject(rejection))
        }
        Err(error) => Err(map_ws_error(error)),
    }
}

fn websocket_url(plan: &WsHandshakePlan) -> Result<url::Url, WsConnectionError> {
    let mut url = plan.upstream.base_url.clone();
    let scheme = match url.scheme() {
        "http" => "ws",
        "https" => "wss",
        _ => {
            return Err(WsConnectionError::Transport(
                "unsupported upstream scheme for websocket".to_string(),
            ));
        }
    };
    url.set_scheme(scheme)
        .map_err(|_| WsConnectionError::Transport("invalid websocket scheme".to_string()))?;
    url.set_path(&plan.key.path);
    url.set_query(plan.key.query.as_deref());
    Ok(url)
}

fn end_to_end_response_headers(headers: &HeaderMap) -> HeaderMap {
    let mut output = filter_response_headers(headers);
    for name in WS_RESPONSE_HEADERS {
        output.remove(name);
    }
    output
}

fn map_ws_error(error: WsError) -> WsConnectionError {
    match error {
        WsError::Io(error) => {
            WsConnectionError::Transport(format!("websocket io error: {}", error.kind()))
        }
        WsError::Tls(_) => WsConnectionError::Transport("websocket tls error".to_string()),
        WsError::Url(_) => WsConnectionError::Transport("invalid websocket URL".to_string()),
        WsError::Http(_) => {
            WsConnectionError::Transport("unexpected websocket HTTP response".to_string())
        }
        WsError::Protocol(error) => WsConnectionError::Protocol(error.to_string()),
        _ => WsConnectionError::Transport("websocket connection failed".to_string()),
    }
}
