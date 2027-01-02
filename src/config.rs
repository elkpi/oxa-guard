use std::collections::{BTreeMap, BTreeSet};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use url::Url;

use crate::route::{Action, Face, TargetFace};

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct Config {
    #[serde(default)]
    pub server: ServerConfig,
    #[serde(default)]
    pub logging: LoggingConfig,
    #[serde(default)]
    pub metrics: MetricsConfig,
    #[serde(default)]
    pub upstreams: BTreeMap<String, UpstreamConfig>,
    #[serde(default)]
    pub routes: Vec<RouteConfig>,
    #[serde(default)]
    pub guards: GuardsConfig,
    #[serde(default)]
    pub classifiers: BTreeMap<String, ClassifierConfig>,
    /// Inject the Codex review model into Codex model catalog responses in memory.
    #[serde(default = "default_codex_catalog_inject")]
    pub codex_catalog_inject: bool,
    /// Model slug injected into Codex model catalog responses for auto review.
    #[serde(default = "default_codex_catalog_model")]
    pub codex_catalog_model: String,
    /// Reviewer selection policy in model catalog responses: "gateway" or "upstream".
    #[serde(default = "default_codex_catalog_reviewer_policy")]
    pub codex_catalog_reviewer_policy: String,
    /// Optional override for the injected reviewer policy_template (default: bundled official policy).
    #[serde(default)]
    pub codex_catalog_policy_template: Option<String>,
    /// Optional override for the injected reviewer node_repl_policy (default: bundled official policy).
    #[serde(default)]
    pub codex_catalog_node_repl_policy: Option<String>,
    /// Unknown configuration field paths ignored during `Config::load`.
    #[serde(skip)]
    pub ignored_fields: Vec<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ServerConfig {
    #[serde(default = "default_listen")]
    pub listen: SocketAddr,
    #[serde(default = "default_max_body_bytes")]
    pub max_body_bytes: usize,
    #[serde(default = "default_connect_timeout", with = "humantime_serde")]
    pub upstream_connect_timeout: Duration,
    #[serde(default = "default_read_timeout", with = "humantime_serde")]
    pub upstream_read_timeout: Duration,
    #[serde(default = "default_stream_idle_timeout", with = "humantime_serde")]
    pub stream_idle_timeout: Duration,
    #[serde(default = "default_shutdown_grace", with = "humantime_serde")]
    pub shutdown_grace: Duration,
}

impl Default for ServerConfig {
    fn default() -> Self {
        Self {
            listen: default_listen(),
            max_body_bytes: default_max_body_bytes(),
            upstream_connect_timeout: default_connect_timeout(),
            upstream_read_timeout: default_read_timeout(),
            stream_idle_timeout: default_stream_idle_timeout(),
            shutdown_grace: default_shutdown_grace(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct LoggingConfig {
    #[serde(default = "default_log_level")]
    pub level: String,
    #[serde(default = "default_log_format")]
    pub format: String,
    /// Optional local log file path. Relative paths resolve against the config file directory.
    #[serde(default)]
    pub file: Option<PathBuf>,
    #[serde(default)]
    pub rotation: LogRotation,
    /// Optional single-file size limit, e.g. `10M` or `1G` (1024-based).
    /// A plain byte count is also accepted.
    #[serde(default, deserialize_with = "deserialize_max_file_size")]
    pub max_file_size: Option<u64>,
    /// Maximum number of rotated log files kept (excluding the current file).
    #[serde(default = "default_max_log_files")]
    pub max_log_files: usize,
    #[serde(default)]
    pub log_request_bodies: bool,
    #[serde(default)]
    pub log_response_bodies: bool,
    /// Optional prefix for `session_id` in request logs; session headers stay unchanged.
    #[serde(default)]
    pub session_id_prefix: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum LogRotation {
    Minutely,
    Hourly,
    #[default]
    Daily,
}

impl Default for LoggingConfig {
    fn default() -> Self {
        Self {
            level: default_log_level(),
            format: default_log_format(),
            file: None,
            rotation: LogRotation::default(),
            max_file_size: None,
            max_log_files: default_max_log_files(),
            log_request_bodies: false,
            log_response_bodies: false,
            session_id_prefix: None,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct MetricsConfig {
    #[serde(default = "default_metrics_enabled")]
    pub enabled: bool,
    #[serde(default = "default_metrics_path")]
    pub path: String,
}

impl Default for MetricsConfig {
    fn default() -> Self {
        Self {
            enabled: default_metrics_enabled(),
            path: default_metrics_path(),
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct UpstreamConfig {
    pub base_url: Url,
    /// Static gateway-side API key used instead of forwarding the client's credentials.
    #[serde(default)]
    pub api_key: Option<String>,
    #[serde(default)]
    pub headers: BTreeMap<String, String>,
    /// Whether this upstream supports Responses WebSocket transport.
    #[serde(default)]
    pub supports_websockets: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct GuardsConfig {
    #[serde(default)]
    pub claude_safeguards: Option<ClaudeSafeguardsConfig>,
    #[serde(default)]
    pub dsh_review: Option<DshReviewConfig>,
    #[serde(default)]
    pub codex_review: Option<CodexReviewConfig>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ClaudeSafeguardsConfig {
    pub classifier: String,
    #[serde(default = "default_true")]
    pub strip_safeguards: bool,
    #[serde(default = "default_true")]
    pub strip_beta_header: bool,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct DshReviewConfig {
    pub model: String,
    #[serde(default)]
    pub reasoning: Option<String>,
    #[serde(default = "default_true")]
    pub restore_response_model: bool,
    #[serde(default = "default_on_error")]
    pub on_error: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct CodexReviewConfig {
    pub model: String,
    #[serde(default)]
    pub reasoning: Option<String>,
    #[serde(default = "default_true")]
    pub restore_response_model: bool,
    #[serde(default = "default_on_error")]
    pub on_error: String,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct ClassifierConfig {
    pub upstream: String,
    #[serde(default = "default_classifier_face")]
    pub face: Face,
    pub model: String,
    #[serde(default)]
    pub temperature: f32,
    #[serde(default = "default_classifier_timeout", with = "humantime_serde")]
    pub timeout: Duration,
    #[serde(default = "default_max_input_chars")]
    pub max_input_chars: usize,
    #[serde(default = "default_entry_max_chars")]
    pub entry_max_chars: usize,
    #[serde(default = "default_tool_result_max_chars")]
    pub tool_result_max_chars: usize,
    #[serde(default = "default_true")]
    pub fail_closed: bool,
    #[serde(default = "default_auth")]
    pub auth: String,
    /// Inline classifier system prompt. Mutually exclusive with `policy_file`.
    #[serde(default)]
    pub policy: Option<String>,
    /// File containing the classifier system prompt. Relative paths resolve against
    /// the configuration file directory. Mutually exclusive with `policy`.
    #[serde(default)]
    pub policy_file: Option<PathBuf>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct RouteConfig {
    pub name: String,
    #[serde(default = "default_priority")]
    pub priority: u32,
    #[serde(rename = "match")]
    pub match_: MatchConfig,
    #[serde(default)]
    pub action: Action,
    #[serde(default)]
    pub guard: Option<String>,
    pub upstream: String,
    #[serde(default)]
    pub source: Option<Face>,
    #[serde(default)]
    pub target: TargetFace,
    #[serde(default)]
    pub rewrite_path: Option<String>,
    #[serde(default)]
    pub model: Option<String>,
    #[serde(default)]
    pub reasoning: Option<String>,
    #[serde(default)]
    pub response_model: Option<String>,
    #[serde(default)]
    pub on_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct MatchConfig {
    #[serde(default)]
    pub path: Option<String>,
    #[serde(default)]
    pub path_prefix: Option<String>,
    #[serde(default, deserialize_with = "string_or_vec::deserialize")]
    pub model: Vec<String>,
    #[serde(default, deserialize_with = "string_or_vec::deserialize")]
    pub system_prefix: Vec<String>,
    #[serde(default)]
    pub header: BTreeMap<String, String>,
    #[serde(default)]
    pub protocol: Option<Face>,
}

#[derive(Debug, Error)]
pub enum ConfigError {
    #[error("read config: {0}")]
    Io(#[from] std::io::Error),
    #[error("parse config: {0}")]
    Toml(#[from] toml::de::Error),
    #[error("invalid config: {0}")]
    Validation(String),
}

impl Config {
    pub fn load(path: &Path) -> Result<Self, ConfigError> {
        let text = std::fs::read_to_string(path)?;
        let input: toml::Value = toml::from_str(&text)?;
        let mut config: Self = toml::from_str(&text)?;
        config.resolve_paths(path.parent());
        config.validate()?;
        if let Ok(known) = toml::Value::try_from(&config) {
            collect_unknown_fields(&input, &known, "", &mut config.ignored_fields);
        }
        Ok(config)
    }

    /// Logs ignored unknown config fields as `WARN`.
    ///
    /// Call after logging initialization so the configured filter and writer apply.
    pub fn log_ignored_fields(&self) {
        for field in &self.ignored_fields {
            tracing::warn!(field = %field, "unknown config field ignored");
        }
    }

    fn resolve_paths(&mut self, base_dir: Option<&Path>) {
        let Some(base_dir) = base_dir.filter(|dir| !dir.as_os_str().is_empty()) else {
            return;
        };
        for classifier in self.classifiers.values_mut() {
            if let Some(policy_file) = &classifier.policy_file
                && policy_file.is_relative()
            {
                classifier.policy_file = Some(base_dir.join(policy_file));
            }
        }
        if let Some(file) = &mut self.logging.file
            && file.is_relative()
            && !file.as_os_str().is_empty()
        {
            *file = base_dir.join(file.as_path());
        }
    }

    pub fn validate(&self) -> Result<(), ConfigError> {
        if self
            .logging
            .file
            .as_ref()
            .is_some_and(|file| file.as_os_str().is_empty())
        {
            return Err(ConfigError::Validation(
                "logging.file must not be empty".to_string(),
            ));
        }
        if self.logging.max_file_size == Some(0) {
            return Err(ConfigError::Validation(
                "logging.max_file_size must be greater than 0".to_string(),
            ));
        }
        if self.logging.max_log_files == 0 {
            return Err(ConfigError::Validation(
                "logging.max_log_files must be greater than 0".to_string(),
            ));
        }
        if self
            .logging
            .session_id_prefix
            .as_ref()
            .is_some_and(|prefix| prefix.chars().any(char::is_control))
        {
            return Err(ConfigError::Validation(
                "logging.session_id_prefix must not contain control characters".to_string(),
            ));
        }
        if self.codex_catalog_inject {
            if self.codex_catalog_model.trim().is_empty() {
                return Err(ConfigError::Validation(
                    "codex_catalog_model must not be empty".to_string(),
                ));
            }
            for (name, value) in [
                (
                    "codex_catalog_policy_template",
                    &self.codex_catalog_policy_template,
                ),
                (
                    "codex_catalog_node_repl_policy",
                    &self.codex_catalog_node_repl_policy,
                ),
            ] {
                if value.as_deref().is_some_and(|text| text.trim().is_empty()) {
                    return Err(ConfigError::Validation(format!(
                        "{name} must not be empty or whitespace"
                    )));
                }
            }
        }
        if self.codex_catalog_reviewer_policy != "gateway"
            && self.codex_catalog_reviewer_policy != "upstream"
        {
            return Err(ConfigError::Validation(
                "codex_catalog_reviewer_policy must be \"gateway\" or \"upstream\"".to_string(),
            ));
        }
        if self.codex_catalog_inject {
            let has_reviewer_route = self
                .routes
                .iter()
                .any(|route| route.guard.as_deref() == Some("codex_review"));
            if has_reviewer_route
                && !self.routes.iter().any(|route| {
                    route.guard.as_deref() == Some("codex_review")
                        && (route.match_.model.is_empty()
                            || route.match_.model.contains(&self.codex_catalog_model))
                })
            {
                return Err(ConfigError::Validation(format!(
                    "codex_catalog_model \"{}\" is not matched by any codex_review route's match.model; add it to a codex_review route or change codex_catalog_model",
                    self.codex_catalog_model
                )));
            }
        }
        if self.upstreams.is_empty() {
            return Err(ConfigError::Validation(
                "at least one upstream is required".to_string(),
            ));
        }
        for (name, upstream) in &self.upstreams {
            if let Some(api_key) = &upstream.api_key
                && (api_key.is_empty() || http::header::HeaderValue::from_str(api_key).is_err())
            {
                return Err(ConfigError::Validation(format!(
                    "upstreams.{name}.api_key must be a non-empty HTTP header value"
                )));
            }
            for (header_name, header_value) in &upstream.headers {
                if http::header::HeaderName::from_bytes(header_name.as_bytes()).is_err()
                    || http::header::HeaderValue::from_str(header_value).is_err()
                {
                    return Err(ConfigError::Validation(format!(
                        "upstreams.{name}.headers has invalid header for key {header_name:?}"
                    )));
                }
            }
        }

        let mut names = BTreeSet::new();
        for route in &self.routes {
            if !names.insert(route.name.clone()) {
                return Err(ConfigError::Validation(format!(
                    "duplicate route name: {}",
                    route.name
                )));
            }
            if !self.upstreams.contains_key(&route.upstream) {
                return Err(ConfigError::Validation(format!(
                    "route {} references unknown upstream {}",
                    route.name, route.upstream
                )));
            }
            match route.action {
                Action::Guard if route.guard.is_none() => {
                    return Err(ConfigError::Validation(format!(
                        "route {} has action=guard but no guard",
                        route.name
                    )));
                }
                Action::Passthrough if route.guard.is_some() => {
                    return Err(ConfigError::Validation(format!(
                        "route {} has action=passthrough but specifies a guard",
                        route.name
                    )));
                }
                _ => {}
            }
            if let Some(guard) = &route.guard {
                let known = match guard.as_str() {
                    "claude_safeguards" => self.guards.claude_safeguards.is_some(),
                    "dsh_review" => self.guards.dsh_review.is_some(),
                    "codex_review" => self.guards.codex_review.is_some(),
                    _ => false,
                };
                if !known {
                    return Err(ConfigError::Validation(format!(
                        "route {} references unknown guard {}",
                        route.name, guard
                    )));
                }
            }
        }

        if let Some(claude) = &self.guards.claude_safeguards
            && !self.classifiers.contains_key(&claude.classifier)
        {
            return Err(ConfigError::Validation(format!(
                "claude_safeguards references unknown classifier {}",
                claude.classifier
            )));
        }

        for (name, classifier) in &self.classifiers {
            if !self.upstreams.contains_key(&classifier.upstream) {
                return Err(ConfigError::Validation(format!(
                    "classifier {name} references unknown upstream {}",
                    classifier.upstream
                )));
            }
            match (&classifier.policy, &classifier.policy_file) {
                (Some(_), Some(_)) => {
                    return Err(ConfigError::Validation(format!(
                        "classifier {name} sets both policy and policy_file"
                    )));
                }
                (Some(policy), None) if policy.trim().is_empty() => {
                    return Err(ConfigError::Validation(format!(
                        "classifier {name} has an empty policy"
                    )));
                }
                (None, Some(path)) => {
                    let content = std::fs::read_to_string(path).map_err(|error| {
                        ConfigError::Validation(format!(
                            "classifier {name} policy_file {}: {error}",
                            path.display()
                        ))
                    })?;
                    if content.trim().is_empty() {
                        return Err(ConfigError::Validation(format!(
                            "classifier {name} policy_file {} is empty",
                            path.display()
                        )));
                    }
                }
                _ => {}
            }
        }

        Ok(())
    }
}

mod string_or_vec {
    use serde::{Deserialize, Deserializer};

    pub fn deserialize<'de, D>(deserializer: D) -> Result<Vec<String>, D::Error>
    where
        D: Deserializer<'de>,
    {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum OneOrMany {
            One(String),
            Many(Vec<String>),
        }

        match OneOrMany::deserialize(deserializer)? {
            OneOrMany::One(value) => Ok(vec![value]),
            OneOrMany::Many(values) => Ok(values),
        }
    }
}

fn default_listen() -> SocketAddr {
    SocketAddr::from(([127, 0, 0, 1], 3426))
}

fn default_max_body_bytes() -> usize {
    32 * 1024 * 1024
}

fn default_connect_timeout() -> Duration {
    Duration::from_secs(10)
}

fn default_read_timeout() -> Duration {
    Duration::from_secs(600)
}

fn default_stream_idle_timeout() -> Duration {
    Duration::from_secs(600)
}

fn default_shutdown_grace() -> Duration {
    Duration::from_secs(10)
}

fn default_codex_catalog_inject() -> bool {
    true
}

fn default_codex_catalog_model() -> String {
    "codex-auto-review".to_string()
}

fn default_codex_catalog_reviewer_policy() -> String {
    "gateway".to_string()
}

fn default_log_level() -> String {
    "info".to_string()
}

fn default_log_format() -> String {
    "text".to_string()
}

fn default_max_log_files() -> usize {
    30
}

fn deserialize_max_file_size<'de, D>(deserializer: D) -> Result<Option<u64>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum SizeValue {
        Text(String),
        Bytes(u64),
    }

    match Option::<SizeValue>::deserialize(deserializer)? {
        None => Ok(None),
        Some(SizeValue::Bytes(bytes)) => Ok(Some(bytes)),
        Some(SizeValue::Text(text)) => parse_max_file_size(&text)
            .map(Some)
            .map_err(serde::de::Error::custom),
    }
}

fn parse_max_file_size(value: &str) -> Result<u64, String> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err("invalid max_file_size: empty value".to_string());
    }
    let digits_end = trimmed
        .char_indices()
        .take_while(|(_, ch)| ch.is_ascii_digit())
        .map(|(index, ch)| index + ch.len_utf8())
        .last()
        .unwrap_or(0);
    if digits_end == 0 {
        return Err(format!(
            "invalid max_file_size {value:?}: expected digits with optional K/M/G/T unit"
        ));
    }
    let (digits, unit) = trimmed.split_at(digits_end);
    let unit = unit.trim();
    let multiplier: u64 = match unit.to_ascii_lowercase().as_str() {
        "" | "b" => 1,
        "k" | "kb" | "kib" => 1024,
        "m" | "mb" | "mib" => 1024 * 1024,
        "g" | "gb" | "gib" => 1024 * 1024 * 1024,
        "t" | "tb" | "tib" => 1024 * 1024 * 1024 * 1024,
        _ => {
            return Err(format!(
                "invalid max_file_size unit {unit:?} in {value:?} (use K/M/G/T or KiB/MiB/GiB/TiB)"
            ));
        }
    };
    let number: u64 = digits
        .parse()
        .map_err(|_| format!("invalid max_file_size number in {value:?}"))?;
    number
        .checked_mul(multiplier)
        .ok_or_else(|| format!("max_file_size {value:?} is too large"))
}

fn default_metrics_enabled() -> bool {
    true
}

fn default_metrics_path() -> String {
    "/metrics".to_string()
}

fn default_priority() -> u32 {
    100
}

fn default_true() -> bool {
    true
}

fn collect_unknown_fields(
    input: &toml::Value,
    known: &toml::Value,
    path: &str,
    out: &mut Vec<String>,
) {
    match (input, known) {
        (toml::Value::Table(input_table), toml::Value::Table(known_table)) => {
            for (key, value) in input_table {
                let child_path = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                match known_table.get(key) {
                    Some(known_value) => {
                        collect_unknown_fields(value, known_value, &child_path, out);
                    }
                    None => out.push(child_path),
                }
            }
        }
        (toml::Value::Array(input_items), toml::Value::Array(known_items)) => {
            for (index, item) in input_items.iter().enumerate() {
                if let Some(known_item) = known_items.get(index) {
                    collect_unknown_fields(item, known_item, &format!("{path}[{index}]"), out);
                }
            }
        }
        _ => {}
    }
}

fn default_on_error() -> String {
    "fail".to_string()
}

fn default_classifier_face() -> Face {
    Face::AnthropicMessages
}

fn default_classifier_timeout() -> Duration {
    Duration::from_secs(30)
}

fn default_max_input_chars() -> usize {
    24_000
}

fn default_entry_max_chars() -> usize {
    2_000
}

fn default_tool_result_max_chars() -> usize {
    500
}

fn default_auth() -> String {
    "inherit".to_string()
}

#[cfg(test)]
mod tests {
    use std::io::Write;
    use std::sync::{Arc, Mutex};

    use super::*;

    #[derive(Clone, Default)]
    struct SharedBuf(Arc<Mutex<Vec<u8>>>);

    impl Write for SharedBuf {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(buf);
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    #[test]
    fn log_ignored_fields_emits_warn_lines() {
        let dir =
            std::env::temp_dir().join(format!("oxa-guard-config-unit-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("unknown-warn.toml");
        std::fs::write(
            &path,
            r#"
[logging]
typo_level = "info"

[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
"#,
        )
        .unwrap();
        let config = Config::load(&path).unwrap();

        let buf = SharedBuf::default();
        let writer = buf.clone();
        let subscriber = tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::with_default(subscriber, || {
            config.log_ignored_fields();
        });

        let text = String::from_utf8(buf.0.lock().unwrap().clone()).unwrap();
        assert!(text.contains("WARN"), "{text}");
        assert!(text.contains("logging.typo_level"), "{text}");
        assert!(text.contains("unknown"), "{text}");

        let _ = std::fs::remove_dir_all(&dir);
    }
}
