use std::fs;
use std::path::{Path, PathBuf};
use std::thread;
use std::time::{Duration, Instant};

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

fn log_files(dir: &Path) -> Vec<PathBuf> {
    fs::read_dir(dir)
        .unwrap()
        .filter_map(|entry| entry.ok())
        .map(|entry| entry.path())
        .filter(|path| {
            fs::symlink_metadata(path).is_ok_and(|meta| meta.file_type().is_file())
                && path.extension().is_some_and(|ext| ext == "log")
        })
        .collect()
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
        max_file_size: Some(64),
        max_log_files: 2,
    }
}

#[test]
fn file_logging_rotates_on_size_and_keeps_max_log_files() {
    let dir = temp_dir("rotate");
    let guard = logging::init(&logging_config(&dir)).unwrap();

    for index in 0..8 {
        tracing::error!("rotation message {index}");
    }
    guard.flush().unwrap();

    let current = dir.join("oxa-guard.log");
    let current_meta = fs::symlink_metadata(&current).unwrap();
    assert!(
        current_meta.file_type().is_symlink(),
        "current log path should be a symlink: {current:?}"
    );
    let target = fs::read_link(&current).unwrap();
    let target_name = target.file_name().unwrap().to_string_lossy().to_string();
    assert!(
        target_name.starts_with("oxa-guard_") && target_name.ends_with(".log"),
        "unexpected current log target: {target:?}"
    );
    assert!(
        !target_name.contains("rCURRENT"),
        "unexpected rCURRENT naming: {target:?}"
    );
    let current_text = fs::read_to_string(&current).unwrap();
    assert!(
        current_text.contains("rotation message 7"),
        "latest event should be in the current file: {current_text:?}"
    );
    assert!(
        !current_text.contains("rotation message 6"),
        "previous event should have been rotated away: {current_text:?}"
    );
    assert!(
        !current_text.contains('\u{1b}'),
        "log files should not contain ANSI escape codes: {current_text:?}"
    );

    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let files = log_files(&dir);
        if files.len() == 2 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "expected current + 1 rotated log file, got {files:?}"
        );
        thread::sleep(Duration::from_millis(20));
    }

    let files = log_files(&dir);
    assert_eq!(files.len(), 2, "{files:?}");
    let current_target = fs::canonicalize(&target).unwrap();
    let rotated: Vec<_> = files
        .iter()
        .filter(|path| fs::canonicalize(path).unwrap() != current_target)
        .collect();
    assert_eq!(rotated.len(), 1, "{rotated:?}");
    for path in rotated {
        let text = fs::read_to_string(path).unwrap();
        assert!(text.contains("rotation message"), "{path:?}: {text:?}");
    }

    drop(guard);
    let _ = fs::remove_dir_all(&dir);
}
