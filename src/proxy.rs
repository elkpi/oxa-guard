use std::collections::BTreeMap;
use std::time::Duration;

use axum::body::Body;
use axum::extract::Request;
use http::HeaderMap;
use reqwest::Client;
use thiserror::Error;
use url::Url;

use crate::config::{Config, RouteConfig};

const HOP_BY_HOP: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

#[derive(Debug, Error)]
pub enum ProxyError {
    #[error("unknown upstream: {0}")]
    UnknownUpstream(String),
    #[error("upstream request failed: {0}")]
    Request(#[from] reqwest::Error),
}

pub struct Proxy {
    client: Client,
    upstreams: BTreeMap<String, Url>,
}

impl Proxy {
    #[allow(deprecated)]
    pub fn new(config: &Config) -> Result<Self, ProxyError> {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let client = Client::builder()
            .connect_timeout(config.server.upstream_connect_timeout)
            .read_timeout(config.server.upstream_read_timeout)
            .pool_idle_timeout(Duration::from_secs(90))
            .build()?;
        let upstreams = config
            .upstreams
            .iter()
            .map(|(name, upstream)| (name.clone(), upstream.base_url.clone()))
            .collect();
        Ok(Self { client, upstreams })
    }

    pub async fn forward(
        &self,
        req: Request<Body>,
        route: &RouteConfig,
    ) -> Result<axum::response::Response, ProxyError> {
        let upstream = self.forward_upstream(req, route).await?;
        let status = upstream.status();
        let headers = filter_response_headers(upstream.headers());
        let stream = upstream.bytes_stream();
        let mut response = axum::response::Response::new(Body::from_stream(stream));
        *response.status_mut() = status;
        *response.headers_mut() = headers;
        Ok(response)
    }

    pub async fn forward_upstream(
        &self,
        req: Request<Body>,
        route: &RouteConfig,
    ) -> Result<reqwest::Response, ProxyError> {
        let base = self
            .upstreams
            .get(&route.upstream)
            .ok_or_else(|| ProxyError::UnknownUpstream(route.upstream.clone()))?;

        let (parts, body) = req.into_parts();
        let mut url = base.clone();
        url.set_path(route.rewrite_path.as_deref().unwrap_or(parts.uri.path()));
        if let Some(query) = parts.uri.query() {
            url.set_query(Some(query));
        }

        let headers = filter_request_headers(&parts.headers);
        let mut builder = self.client.request(parts.method, url);
        for (name, value) in &headers {
            builder = builder.header(name, value);
        }
        let body = reqwest::Body::wrap_stream(body.into_data_stream());
        Ok(builder.body(body).send().await?)
    }
}

fn filter_request_headers(headers: &HeaderMap) -> HeaderMap {
    filter_headers(headers, true)
}

pub(crate) fn filter_response_headers(headers: &HeaderMap) -> HeaderMap {
    filter_headers(headers, false)
}

fn filter_headers(headers: &HeaderMap, is_request: bool) -> HeaderMap {
    let connection_tokens: Vec<String> = headers
        .get_all("connection")
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .map(|value| value.trim().to_ascii_lowercase())
        .filter(|value| !value.is_empty())
        .collect();

    let mut output = HeaderMap::new();
    for (name, value) in headers {
        let name_str = name.as_str().to_ascii_lowercase();
        if HOP_BY_HOP.contains(&name_str.as_str()) {
            continue;
        }
        if connection_tokens.iter().any(|token| token == &name_str) {
            continue;
        }
        if is_request && (name_str == "host" || name_str == "content-length") {
            continue;
        }
        output.append(name.clone(), value.clone());
    }
    output
}
