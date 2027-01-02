use std::fs;
use std::path::{Path, PathBuf};

use oxa_guard::config::{LogRotation, LoggingConfig};
use oxa_guard::logging;

fn temp_dir(name: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!(
        "oxa-guard-logging-tests-{name}-{}",
        std::process::id()
    ));
    let _ = fs::remove_dir_all(&dir);
    fs::create_dir_all(&dir).unwrap();
    dir
}

fn logging_config(dir: &Path) -> LoggingConfig {
    LoggingConfig {
        level: "trace".to_string(),
        format: "json".to_string(),
        log_request_bodies: false,
        log_response_bodies: false,
        session_id_prefix: None,
        file: Some(dir.join("oxa-guard.log")),
        rotation: LogRotation::Daily,
        max_file_size: None,
        max_log_files: 7,
    }
}

#[test]
fn file_logging_json_format_writes_structured_lines() {
    let dir = temp_dir("json");
    let guard = logging::init(&logging_config(&dir)).unwrap();

    tracing::error!(route = "smoke", "json file line");
    guard.flush().unwrap();

    let current = dir.join("oxa-guard.log");
    let text = fs::read_to_string(&current).unwrap();
    let record = text
        .lines()
        .filter_map(|line| serde_json::from_str::<serde_json::Value>(line).ok())
        .find(|value| value["fields"]["message"] == "json file line")
        .unwrap_or_else(|| panic!("no matching json line in {text:?}"));
    assert_eq!(record["fields"]["route"], "smoke");
    assert_eq!(record["level"], "ERROR");

    drop(guard);
    let _ = fs::remove_dir_all(&dir);
}
