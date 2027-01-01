use std::sync::Arc;

use axum::body::Body;
use axum::extract::{Request, State};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use bytes::{Bytes, BytesMut};
use http::StatusCode;
use http_body_util::BodyExt;
use serde_json::json;

use crate::config::Config;
use crate::metrics::Metrics;
use crate::proxy::Proxy;
use crate::route::{Action, RequestMeta, RouteMatcher};

#[derive(Clone)]
struct AppState {
    config: Arc<Config>,
    matcher: Arc<RouteMatcher>,
    proxy: Arc<Proxy>,
    metrics: Arc<Metrics>,
}

pub fn build_router(config: Config) -> Router {
    let matcher = RouteMatcher::new(config.routes.clone());
    let proxy = Proxy::new(&config).expect("validated config must build a proxy client");
    let state = AppState {
        config: Arc::new(config),
        matcher: Arc::new(matcher),
        proxy: Arc::new(proxy),
        metrics: Arc::new(Metrics::new()),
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
    let router = build_router(config);
    let listener = tokio::net::TcpListener::bind(listen).await?;
    tracing::info!(%listen, "oxa-guard listening");
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await?;
    Ok(())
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
    state.metrics.requests_total.inc();

    let (parts, body) = req.into_parts();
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

    if route.action == Action::Guard {
        state.metrics.errors_total.inc();
        return error_response(
            StatusCode::NOT_IMPLEMENTED,
            "guard is not implemented in M1",
        );
    }

    let req = if let Some(bytes) = body_bytes {
        Request::from_parts(parts, Body::from(bytes))
    } else {
        Request::from_parts(parts, body.expect("body is present"))
    };

    match state.proxy.forward(req, route).await {
        Ok(response) => response,
        Err(error) => {
            state.metrics.errors_total.inc();
            tracing::warn!(%error, route = %route.name, "upstream request failed");
            error_response(StatusCode::BAD_GATEWAY, &error.to_string())
        }
    }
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

fn error_response(status: StatusCode, message: &str) -> Response {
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
