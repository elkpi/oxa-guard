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
        format: "text".to_string(),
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
fn dropping_logging_guard_flushes_file_logs() {
    let dir = temp_dir("shutdown");
    let guard = logging::init(&logging_config(&dir)).unwrap();

    tracing::error!("flush on drop message");
    drop(guard);

    let current = dir.join("oxa-guard.log");
    let text = fs::read_to_string(&current).unwrap();
    assert!(
        text.contains("flush on drop message"),
        "buffered logs should be flushed on shutdown: {text:?}"
    );

    let _ = fs::remove_dir_all(&dir);
}
