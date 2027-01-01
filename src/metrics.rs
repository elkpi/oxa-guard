use prometheus_client::encoding::text::encode;
use prometheus_client::metrics::counter::Counter;
use prometheus_client::registry::Registry;

pub struct Metrics {
    pub requests_total: Counter<u64>,
    pub errors_total: Counter<u64>,
    registry: Registry,
}

impl Metrics {
    pub fn new() -> Self {
        let mut registry = Registry::default();
        let requests_total = Counter::<u64>::default();
        let errors_total = Counter::<u64>::default();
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
        Self {
            requests_total,
            errors_total,
            registry,
        }
    }

    pub fn encode(&self) -> String {
        let mut output = String::new();
        encode(&mut output, &self.registry).expect("prometheus text encoding cannot fail");
        output
    }
}

impl Default for Metrics {
    fn default() -> Self {
        Self::new()
    }
}
