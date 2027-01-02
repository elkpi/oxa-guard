use std::io::Write;
use std::path::Path;

use anyhow::Context;
use flexi_logger::writers::{ArcFileLogWriter, FileLogWriter, FileLogWriterHandle};
use flexi_logger::{Age, Cleanup, Criterion, FileSpec, Naming, WriteMode};
use tracing_subscriber::field::RecordFields;
use tracing_subscriber::fmt::format::{DefaultFields, FormatFields, Writer};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, fmt, registry};

use crate::config::{LogRotation, LoggingConfig};

/// Field formatter with its own cache type so the plain file layer does not
/// reuse ANSI-styled span fields cached by the stdout layer.
#[derive(Debug, Default)]
struct PlainFields(DefaultFields);

impl<'writer> FormatFields<'writer> for PlainFields {
    fn format_fields<R: RecordFields>(
        &self,
        writer: Writer<'writer>,
        fields: R,
    ) -> std::fmt::Result {
        self.0.format_fields(writer, fields)
    }
}

/// Keeps the logging backend resources alive until the process exits.
pub struct LoggingGuard {
    file_writer: Option<ArcFileLogWriter>,
    _file_handle: Option<FileLogWriterHandle>,
}

impl LoggingGuard {
    /// Flushes buffered log lines to the log file.
    pub fn flush(&self) -> std::io::Result<()> {
        if let Some(writer) = &self.file_writer {
            let mut writer = writer.clone();
            writer.flush()?;
        }
        Ok(())
    }
}

/// Installs the global tracing subscriber.
///
/// Always logs to stdout. When `logging.file` is set, formatted log lines are
/// also written to a local file with local-time rotation, optional size-based
/// rotation, and a bounded number of rotated files.
pub fn init(logging: &LoggingConfig) -> anyhow::Result<LoggingGuard> {
    install_safe_panic_hook();
    install_safe_panic_hook();
    let mut env_filter =
        EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new(&logging.level));
    for directive in ["tungstenite=warn", "tokio_tungstenite=warn"] {
        if let Ok(directive) = directive.parse() {
            env_filter = env_filter.add_directive(directive);
        }
    }

    let (file_writer, file_handle) = match &logging.file {
        Some(path) => {
            let (writer, handle) = build_file_writer(logging, path)?;
            (Some(writer), Some(handle))
        }
        None => (None, None),
    };

    match (logging.format == "json", &file_writer) {
        (true, Some(writer)) => {
            let writer = writer.clone();
            registry()
                .with(env_filter)
                .with(fmt::layer().json().with_writer(std::io::stdout))
                .with(
                    fmt::layer()
                        .json()
                        .with_ansi(false)
                        .with_writer(move || writer.clone()),
                )
                .try_init()
                .context("initialize tracing subscriber")?;
        }
        (true, None) => {
            registry()
                .with(env_filter)
                .with(fmt::layer().json().with_writer(std::io::stdout))
                .try_init()
                .context("initialize tracing subscriber")?;
        }
        (false, Some(writer)) => {
            let writer = writer.clone();
            registry()
                .with(env_filter)
                .with(fmt::layer().with_writer(std::io::stdout))
                .with(
                    fmt::layer()
                        .with_ansi(false)
                        .fmt_fields(PlainFields::default())
                        .with_writer(move || writer.clone()),
                )
                .try_init()
                .context("initialize tracing subscriber")?;
        }
        (false, None) => {
            registry()
                .with(env_filter)
                .with(fmt::layer().with_writer(std::io::stdout))
                .try_init()
                .context("initialize tracing subscriber")?;
        }
    }

    Ok(LoggingGuard {
        file_writer,
        _file_handle: file_handle,
    })
}

fn build_file_writer(
    logging: &LoggingConfig,
    path: &Path,
) -> anyhow::Result<(ArcFileLogWriter, FileLogWriterHandle)> {
    let path = if path.is_relative() {
        std::env::current_dir()
            .context("resolve current directory for logging.file")?
            .join(path)
    } else {
        path.to_path_buf()
    };
    let file_spec = FileSpec::try_from(path.clone())
        .with_context(|| format!("invalid logging.file {}", path.display()))?;
    FileLogWriter::builder(file_spec)
        .rotate(
            rotation_criterion(logging),
            Naming::TimestampsCustomFormat {
                current_infix: None,
                format: file_name_format(logging.rotation),
            },
            Cleanup::KeepLogFiles(logging.max_log_files),
        )
        .append()
        .write_mode(WriteMode::BufferAndFlush)
        .create_symlink(path.clone())
        .try_build_with_handle()
        .with_context(|| format!("initialize log file {}", path.display()))
}

fn file_name_format(rotation: LogRotation) -> &'static str {
    match rotation {
        LogRotation::Minutely => "%Y-%m-%d-%H-%M",
        LogRotation::Hourly => "%Y-%m-%d-%H",
        LogRotation::Daily => "%Y-%m-%d",
    }
}

fn rotation_criterion(logging: &LoggingConfig) -> Criterion {
    let age = match logging.rotation {
        LogRotation::Minutely => Age::Minute,
        LogRotation::Hourly => Age::Hour,
        LogRotation::Daily => Age::Day,
    };
    match logging.max_file_size {
        Some(max_size) => Criterion::AgeOrSize(age, max_size),
        None => Criterion::Age(age),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn criterion(rotation: LogRotation, max_file_size: Option<u64>) -> String {
        let logging = LoggingConfig {
            rotation,
            max_file_size,
            ..LoggingConfig::default()
        };
        format!("{:?}", rotation_criterion(&logging))
    }

    #[test]
    fn maps_local_time_rotation_to_flexi_age() {
        assert_eq!(criterion(LogRotation::Daily, None), "Age(Day)");
        assert_eq!(criterion(LogRotation::Hourly, None), "Age(Hour)");
        assert_eq!(criterion(LogRotation::Minutely, None), "Age(Minute)");
    }

    #[test]
    fn combines_rotation_and_size_limit() {
        assert_eq!(
            criterion(LogRotation::Daily, Some(1024)),
            "AgeOrSize(Day, 1024)"
        );
    }

    #[test]
    fn maps_rotation_to_file_name_format() {
        assert_eq!(file_name_format(LogRotation::Daily), "%Y-%m-%d");
        assert_eq!(file_name_format(LogRotation::Hourly), "%Y-%m-%d-%H");
        assert_eq!(file_name_format(LogRotation::Minutely), "%Y-%m-%d-%H-%M");
    }
}

#[cfg(test)]
mod safe_panic_tests {
    use super::*;

    #[test]
    fn safe_panic_hook_omits_payload_and_keeps_location() {
        let captured = std::sync::Arc::new(std::sync::Mutex::new(String::new()));
        let sink = captured.clone();
        let prev = install_safe_panic_hook_with(Box::new(move |line| {
            sink.lock().unwrap().push_str(line);
            sink.lock().unwrap().push('\n');
        }));
        let _ = std::panic::catch_unwind(|| panic!("payload-secret-should-not-appear"));
        std::panic::set_hook(prev);

        let text = captured.lock().unwrap().clone();
        assert!(text.contains("panicked at"), "expected location in {text}");
        assert!(text.contains("logging.rs"), "expected file in {text}");
        assert!(
            !text.contains("payload-secret-should-not-appear"),
            "panic hook leaked payload: {text}"
        );
    }
}
fn safe_panic_line(info: &std::panic::PanicHookInfo<'_>) -> String {
    match info.location() {
        Some(loc) => format!(
            "application panicked at {}:{}:{}",
            loc.file(),
            loc.line(),
            loc.column()
        ),
        None => "application panicked at <unknown location>".to_string(),
    }
}

/// Installs the safe panic hook once for production. Never prints panic payloads.
pub fn install_safe_panic_hook() {
    static HOOK: std::sync::Once = std::sync::Once::new();
    HOOK.call_once(|| {
        let _ = install_safe_panic_hook_with(Box::new(|line| tracing::error!("{line}")));
    });
}

fn install_safe_panic_hook_with(
    sink: Box<dyn Fn(&str) + Send + Sync>,
) -> Box<dyn Fn(&std::panic::PanicHookInfo<'_>) + Send + Sync + 'static> {
    let prev = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |info| {
        sink(&safe_panic_line(info));
    }));
    prev
}
