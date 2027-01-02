use prometheus_client::encoding::EncodeLabelSet;
use prometheus_client::encoding::text::encode;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::metrics::family::Family;
use prometheus_client::metrics::gauge::Gauge;
use prometheus_client::metrics::histogram::Histogram;
use prometheus_client::registry::Registry;

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct WsConnectionLabels {
    transport: String,
    outcome: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct TransportLabel {
    transport: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct ReasonLabel {
    reason: String,
}

#[derive(Clone, Debug, Hash, PartialEq, Eq, EncodeLabelSet)]
struct WsRequestLabels {
    transport: String,
    route: String,
    guard: String,
}

pub struct ActiveConnectionGuard {
    gauge: Gauge,
}

impl Drop for ActiveConnectionGuard {
    fn drop(&mut self) {
        self.gauge.dec();
    }
}

pub struct Metrics {
    pub requests_total: Counter<u64>,
    pub errors_total: Counter<u64>,
    codex_catalog_injections_total: Counter<u64>,
    websocket_connections_total: Family<WsConnectionLabels, Counter>,
    websocket_active_connections: Family<TransportLabel, Gauge>,
    websocket_fallback_total: Family<ReasonLabel, Counter>,
    websocket_full_retry_total: Counter<u64>,
    websocket_warmup_emulated_total: Counter<u64>,
    websocket_interrupt_transport_cancelled_total: Counter<u64>,
    websocket_errors_total: Family<ReasonLabel, Counter>,
    websocket_request_duration_seconds: Family<WsRequestLabels, Histogram>,
    registry: Registry,
}

impl Metrics {
    pub fn new() -> Self {
        let mut registry = Registry::default();
        let requests_total = Counter::<u64>::default();
        let errors_total = Counter::<u64>::default();
        let codex_catalog_injections_total = Counter::<u64>::default();
        let websocket_connections_total = Family::<WsConnectionLabels, Counter>::default();
        let websocket_active_connections = Family::<TransportLabel, Gauge>::default();
        let websocket_fallback_total = Family::<ReasonLabel, Counter>::default();
        let websocket_full_retry_total = Counter::<u64>::default();
        let websocket_warmup_emulated_total = Counter::<u64>::default();
        let websocket_interrupt_transport_cancelled_total = Counter::<u64>::default();
        let websocket_errors_total = Family::<ReasonLabel, Counter>::default();
        let histogram_constructor: fn() -> Histogram = || {
            Histogram::new([
                0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
            ])
        };
        let websocket_request_duration_seconds =
            Family::<WsRequestLabels, Histogram>::new_with_constructor(histogram_constructor);
        registry.register(
            "oxa_guard_requests",
            "Total requests handled by oxa-guard",
            requests_total.clone(),
        );
        registry.register(
            "oxa_guard_errors",
            "Total requests that failed inside oxa-guard",
            errors_total.clone(),
        );
        registry.register(
            "oxa_guard_codex_catalog_injections",
            "Total reviewer models injected into Codex model catalogs",
            codex_catalog_injections_total.clone(),
        );
        registry.register(
            "oxa_guard_websocket_connections",
            "Total websocket connections handled",
            websocket_connections_total.clone(),
        );
        registry.register(
            "oxa_guard_websocket_active_connections",
            "Currently active websocket connections",
            websocket_active_connections.clone(),
        );
        registry.register(
            "oxa_guard_websocket_fallback",
            "Total native websocket fallbacks to HTTP/SSE",
            websocket_fallback_total.clone(),
        );
        registry.register(
            "oxa_guard_websocket_full_retry",
            "Total HTTP/SSE fallback full retries requested from Codex",
            websocket_full_retry_total.clone(),
        );
        registry.register(
            "oxa_guard_websocket_warmup_emulated",
            "Total locally emulated websocket warmups",
            websocket_warmup_emulated_total.clone(),
        );
        registry.register(
            "oxa_guard_websocket_interrupt_transport_cancelled",
            "Total HTTP/SSE fallback interrupts handled by cancelling transport",
            websocket_interrupt_transport_cancelled_total.clone(),
        );
        registry.register(
            "oxa_guard_websocket_errors",
            "Total websocket protocol and transport errors",
            websocket_errors_total.clone(),
        );
        registry.register(
            "oxa_guard_websocket_request_duration_seconds",
            "Websocket logical request duration in seconds",
            websocket_request_duration_seconds.clone(),
        );
        Self {
            requests_total,
            errors_total,
            codex_catalog_injections_total,
            websocket_connections_total,
            websocket_active_connections,
            websocket_fallback_total,
            websocket_full_retry_total,
            websocket_warmup_emulated_total,
            websocket_interrupt_transport_cancelled_total,
            websocket_errors_total,
            websocket_request_duration_seconds,
            registry,
        }
    }

    pub fn record_codex_catalog_injection(&self) {
        self.codex_catalog_injections_total.inc();
    }

    pub fn encode(&self) -> String {
        let mut output = String::new();
        encode(&mut output, &self.registry).expect("prometheus text encoding cannot fail");
        output
    }

    pub fn record_websocket_connection(&self, transport: &str, outcome: &str) {
        self.websocket_connections_total
            .get_or_create(&WsConnectionLabels {
                transport: bounded_label(transport, &["native_ws", "http_sse", "none"], "none")
                    .to_string(),
                outcome: bounded_label(outcome, &["ok", "error", "rejected"], "error").to_string(),
            })
            .inc();
    }

    pub fn websocket_active_connection_guard(&self, transport: &str) -> ActiveConnectionGuard {
        let gauge = self
            .websocket_active_connections
            .get_or_create(&TransportLabel {
                transport: bounded_label(transport, &["native_ws", "http_sse"], "http_sse")
                    .to_string(),
            })
            .clone();
        gauge.inc();
        ActiveConnectionGuard { gauge }
    }

    pub fn record_websocket_fallback(&self, reason: &str) {
        self.websocket_fallback_total
            .get_or_create(&ReasonLabel {
                reason: bounded_label(reason, &["unsupported_status", "disabled"], "disabled")
                    .to_string(),
            })
            .inc();
    }

    pub fn record_websocket_full_retry(&self) {
        self.websocket_full_retry_total.inc();
    }

    pub fn record_websocket_warmup_emulated(&self) {
        self.websocket_warmup_emulated_total.inc();
    }

    pub fn record_websocket_interrupt_transport_cancelled(&self) {
        self.websocket_interrupt_transport_cancelled_total.inc();
    }

    pub fn record_websocket_error(&self, reason: &str) {
        self.websocket_errors_total
            .get_or_create(&ReasonLabel {
                reason: bounded_label(
                    reason,
                    &["protocol", "transport", "shutdown", "handshake"],
                    "transport",
                )
                .to_string(),
            })
            .inc();
    }

    pub fn observe_websocket_request(
        &self,
        transport: &str,
        route: &str,
        guard: &str,
        seconds: f64,
    ) {
        self.websocket_request_duration_seconds
            .get_or_create(&WsRequestLabels {
                transport: bounded_label(transport, &["native_ws", "http_sse"], "http_sse")
                    .to_string(),
                route: route.to_string(),
                guard: guard.to_string(),
            })
            .observe(seconds);
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}

fn bounded_label<'a>(value: &str, allowed: &[&'a str], default: &'a str) -> &'a str {
    allowed
        .iter()
        .copied()
        .find(|candidate| *candidate == value)
        .unwrap_or(default)
}
