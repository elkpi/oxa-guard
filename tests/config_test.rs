use std::path::PathBuf;

use oxa_guard::config::{Config, LogRotation};

fn write_tmp(name: &str, body: &str) -> PathBuf {
    let dir = std::env::temp_dir().join("oxa-guard-tests");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(name);
    std::fs::write(&path, body).unwrap();
    path
}

#[test]
fn load_minimal_config_and_defaults() {
    let path = write_tmp(
        "minimal.toml",
        r#"
[server]
listen = "127.0.0.1:3426"

[upstreams.magpie]
base_url = "http://127.0.0.1:3425"

[[routes]]
name = "catch-all"
match = { path_prefix = "/" }
action = "passthrough"
upstream = "magpie"
"#,
    );
    let config = Config::load(&path).unwrap();
    assert_eq!(config.server.max_body_bytes, 32 * 1024 * 1024);
    assert_eq!(config.routes[0].priority, 100);
    assert_eq!(config.routes[0].name, "catch-all");
}

#[test]
fn ignores_unknown_fields_and_records_paths() {
    let path = write_tmp(
        "unknown.toml",
        r#"
unknown_top = "abc"

[server]
listen = "127.0.0.1:3426"
unknown_server = true

[logging]
level = "debug"
unknown_log = 123

[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
unknown_up = "x"

[[routes]]
name = "catch-all"
match = { path_prefix = "/", unknown_match = "bar" }
action = "passthrough"
upstream = "magpie"
unknown_route = true
"#,
    );
    let config = Config::load(&path).unwrap();
    assert_eq!(config.logging.level, "debug");
    assert_eq!(config.routes.len(), 1);
    assert_eq!(config.routes[0].name, "catch-all");

    let mut ignored = config.ignored_fields.clone();
    ignored.sort();
    assert_eq!(
        ignored,
        vec![
            "logging.unknown_log".to_string(),
            "routes[0].match.unknown_match".to_string(),
            "routes[0].unknown_route".to_string(),
            "server.unknown_server".to_string(),
            "unknown_top".to_string(),
            "upstreams.magpie.unknown_up".to_string(),
        ],
        "unexpected ignored fields: {:?}",
        config.ignored_fields
    );
}

#[test]
fn reject_duplicate_route_names() {
    let path = write_tmp(
        "duplicate.toml",
        r#"
[server]
listen = "127.0.0.1:3426"

[upstreams.magpie]
base_url = "http://127.0.0.1:3425"

[[routes]]
name = "same"
match = { path_prefix = "/" }
action = "passthrough"
upstream = "magpie"

[[routes]]
name = "same"
match = { path_prefix = "/v1" }
action = "passthrough"
upstream = "magpie"
"#,
    );
    assert!(Config::load(&path).is_err());
}

#[test]
fn reject_unknown_upstream_reference() {
    let path = write_tmp(
        "unknown-upstream.toml",
        r#"
[server]
listen = "127.0.0.1:3426"

[upstreams.magpie]
base_url = "http://127.0.0.1:3425"

[[routes]]
name = "bad"
match = { path_prefix = "/" }
action = "passthrough"
upstream = "missing"
"#,
    );
    assert!(Config::load(&path).is_err());
}

fn config_with_classifier(extra: &str) -> String {
    format!(
        r#"
[server]
listen = "127.0.0.1:3426"

[upstreams.magpie]
base_url = "http://127.0.0.1:3425"

[classifiers.default]
upstream = "magpie"
model = "gpt-luna"
{extra}

[[routes]]
name = "catch-all"
match = {{ path_prefix = "/" }}
action = "passthrough"
upstream = "magpie"
"#
    )
}

fn policy_fixture(name: &str, content: &str) -> PathBuf {
    let dir = std::env::temp_dir().join("oxa-guard-tests");
    std::fs::create_dir_all(&dir).unwrap();
    let path = dir.join(name);
    std::fs::write(&path, content).unwrap();
    path
}

fn toml_string(value: &str) -> String {
    format!("{value:?}")
}

#[test]
fn classifier_accepts_inline_policy() {
    let path = write_tmp(
        "policy-inline.toml",
        &config_with_classifier(r#"policy = "custom policy""#),
    );
    let config = Config::load(&path).unwrap();
    let classifier = &config.classifiers["default"];
    assert_eq!(classifier.policy.as_deref(), Some("custom policy"));
    assert!(classifier.policy_file.is_none());
}

#[test]
fn classifier_accepts_policy_file() {
    let policy_path = policy_fixture("policy.txt", "file policy\n");
    let path = write_tmp(
        "policy-file.toml",
        &config_with_classifier(&format!(
            "policy_file = {}",
            toml_string(&policy_path.display().to_string())
        )),
    );
    let config = Config::load(&path).unwrap();
    let classifier = &config.classifiers["default"];
    assert_eq!(
        classifier.policy_file.as_deref(),
        Some(policy_path.as_path())
    );
    assert!(classifier.policy.is_none());
}

#[test]
fn classifier_policy_file_resolves_relative_to_config_dir() {
    let root = std::env::temp_dir().join("oxa-guard-tests/relative-policy");
    let etc = root.join("etc");
    std::fs::create_dir_all(&etc).unwrap();
    std::fs::write(etc.join("policy.txt"), "relative policy\n").unwrap();
    let config_path = etc.join("oxa-guard.toml");
    std::fs::write(
        &config_path,
        config_with_classifier(r#"policy_file = "policy.txt""#),
    )
    .unwrap();

    let config = Config::load(&config_path).unwrap();
    assert_eq!(
        config.classifiers["default"].policy_file.as_deref(),
        Some(etc.join("policy.txt").as_path())
    );
}

#[test]
fn classifier_rejects_policy_and_policy_file_together() {
    let policy_path = policy_fixture("policy-both.txt", "file policy\n");
    let path = write_tmp(
        "policy-both.toml",
        &config_with_classifier(&format!(
            "policy = \"inline policy\"\npolicy_file = {}",
            toml_string(&policy_path.display().to_string())
        )),
    );
    let error = Config::load(&path).unwrap_err().to_string();
    assert!(error.contains("both policy and policy_file"), "{error}");
}

#[test]
fn classifier_rejects_empty_policy() {
    let path = write_tmp(
        "policy-empty.toml",
        &config_with_classifier(r#"policy = "   ""#),
    );
    let error = Config::load(&path).unwrap_err().to_string();
    assert!(error.contains("empty policy"), "{error}");
}

#[test]
fn classifier_rejects_missing_policy_file() {
    let missing = std::env::temp_dir()
        .join("oxa-guard-tests")
        .join("missing-policy.txt");
    let _ = std::fs::remove_file(&missing);
    let path = write_tmp(
        "policy-missing.toml",
        &config_with_classifier(&format!(
            "policy_file = {}",
            toml_string(&missing.display().to_string())
        )),
    );
    let error = Config::load(&path).unwrap_err().to_string();
    assert!(error.contains("policy_file"), "{error}");
}

#[test]
fn classifier_rejects_empty_policy_file() {
    let policy_path = policy_fixture("policy-empty.txt", " \n\t ");
    let path = write_tmp(
        "policy-file-empty.toml",
        &config_with_classifier(&format!(
            "policy_file = {}",
            toml_string(&policy_path.display().to_string())
        )),
    );
    let error = Config::load(&path).unwrap_err().to_string();
    assert!(error.contains("is empty"), "{error}");
}

fn config_with_logging(logging: &str) -> String {
    format!(
        r#"
[server]
listen = "127.0.0.1:3426"

[logging]
{logging}

[upstreams.magpie]
base_url = "http://127.0.0.1:3425"

[[routes]]
name = "catch-all"
match = {{ path_prefix = "/" }}
action = "passthrough"
upstream = "magpie"
"#
    )
}

#[test]
fn logging_defaults_without_file() {
    let path = write_tmp(
        "logging-defaults.toml",
        &config_with_logging(r#"level = "info""#),
    );
    let config = Config::load(&path).unwrap();
    assert!(config.logging.file.is_none());
    assert_eq!(config.logging.rotation, LogRotation::Daily);
    assert_eq!(config.logging.max_file_size, None);
    assert_eq!(config.logging.max_log_files, 30);
    assert_eq!(config.logging.session_id_prefix, None);
}

#[test]
fn logging_session_id_prefix_parses_optional_value() {
    let path = write_tmp(
        "logging-session-prefix.toml",
        &config_with_logging(r#"session_id_prefix = "node-a:""#),
    );
    let config = Config::load(&path).unwrap();
    assert_eq!(config.logging.session_id_prefix.as_deref(), Some("node-a:"));
}

#[test]
fn logging_session_id_prefix_rejects_control_characters() {
    let path = write_tmp(
        "logging-session-prefix-ctrl.toml",
        &config_with_logging("session_id_prefix = \"bad\\nprefix\""),
    );
    let error = Config::load(&path).unwrap_err().to_string();
    assert!(error.contains("session_id_prefix"), "{error}");
}

#[test]
fn logging_file_rotation_fields_parse() {
    let path = write_tmp(
        "logging-file.toml",
        &config_with_logging(
            r#"
level = "debug"
format = "json"
file = "/var/log/oxa-guard/oxa-guard.log"
rotation = "hourly"
max_file_size = "100M"
max_log_files = 14
"#,
        ),
    );
    let config = Config::load(&path).unwrap();
    assert_eq!(config.logging.level, "debug");
    assert_eq!(config.logging.format, "json");
    assert_eq!(
        config.logging.file.as_deref(),
        Some(std::path::Path::new("/var/log/oxa-guard/oxa-guard.log"))
    );
    assert_eq!(config.logging.rotation, LogRotation::Hourly);
    assert_eq!(config.logging.max_file_size, Some(100 * 1024 * 1024));
    assert_eq!(config.logging.max_log_files, 14);
}

#[test]
fn logging_max_file_size_accepts_human_units() {
    let cases = [
        ("\"10M\"", 10 * 1024 * 1024),
        ("\"1G\"", 1024 * 1024 * 1024),
        ("\"512K\"", 512 * 1024),
        ("\"10m\"", 10 * 1024 * 1024),
        ("\"2MiB\"", 2 * 1024 * 1024),
        ("\"1GB\"", 1024 * 1024 * 1024),
        ("\"2048\"", 2048),
        ("104857600", 104857600),
    ];
    for (index, (value, expected)) in cases.iter().enumerate() {
        let path = write_tmp(
            &format!("logging-size-{index}.toml"),
            &config_with_logging(&format!(
                "file = \"oxa-guard.log\"\nmax_file_size = {value}"
            )),
        );
        let config = Config::load(&path).unwrap();
        assert_eq!(config.logging.max_file_size, Some(*expected), "{value}");
    }
}

#[test]
fn logging_relative_file_resolves_against_config_dir() {
    let root = std::env::temp_dir().join("oxa-guard-tests/relative-logging");
    let etc = root.join("etc");
    std::fs::create_dir_all(&etc).unwrap();
    let config_path = etc.join("oxa-guard.toml");
    std::fs::write(
        &config_path,
        config_with_logging(r#"file = "logs/oxa-guard.log""#),
    )
    .unwrap();

    let config = Config::load(&config_path).unwrap();
    assert_eq!(
        config.logging.file.as_deref(),
        Some(etc.join("logs/oxa-guard.log").as_path())
    );
}

#[test]
fn logging_rejects_invalid_rotation() {
    let path = write_tmp(
        "logging-bad-rotation.toml",
        &config_with_logging(
            r#"
file = "oxa-guard.log"
rotation = "weekly"
"#,
        ),
    );
    let error = Config::load(&path).unwrap_err().to_string();
    assert!(error.contains("weekly"), "{error}");
}

#[test]
fn logging_rejects_zero_max_log_files() {
    let path = write_tmp(
        "logging-zero-files.toml",
        &config_with_logging(
            r#"
file = "oxa-guard.log"
max_log_files = 0
"#,
        ),
    );
    let error = Config::load(&path).unwrap_err().to_string();
    assert!(error.contains("max_log_files"), "{error}");
}

#[test]
fn logging_rejects_zero_max_file_size() {
    for (index, value) in ["0", "\"0M\""].iter().enumerate() {
        let path = write_tmp(
            &format!("logging-zero-size-{index}.toml"),
            &config_with_logging(&format!(
                "file = \"oxa-guard.log\"\nmax_file_size = {value}"
            )),
        );
        let error = Config::load(&path).unwrap_err().to_string();
        assert!(error.contains("max_file_size"), "{value}: {error}");
    }
}

#[test]
fn logging_rejects_invalid_max_file_size() {
    let cases = [
        "\"10X\"",
        "\"\"",
        "\"-1M\"",
        "\"1.5G\"",
        "\"18446744073709551615K\"",
    ];
    for (index, value) in cases.iter().enumerate() {
        let path = write_tmp(
            &format!("logging-bad-size-{index}.toml"),
            &config_with_logging(&format!(
                "file = \"oxa-guard.log\"\nmax_file_size = {value}"
            )),
        );
        let error = Config::load(&path).unwrap_err().to_string();
        assert!(error.contains("max_file_size"), "{value}: {error}");
    }
}

#[test]
fn logging_rejects_empty_file() {
    let path = write_tmp(
        "logging-empty-file.toml",
        &config_with_logging(r#"file = """#),
    );
    let error = Config::load(&path).unwrap_err().to_string();
    assert!(error.contains("logging.file"), "{error}");
}

fn config_with_upstream(extra: &str) -> String {
    format!(
        r#"
[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
{extra}

[[routes]]
name = "catch-all"
match = {{ path_prefix = "/" }}
action = "passthrough"
upstream = "magpie"
"#
    )
}

#[test]
fn upstream_api_key_defaults_to_none_and_parses() {
    let default_cfg = Config::load(&write_tmp(
        "upstream-no-key.toml",
        &config_with_upstream(""),
    ))
    .unwrap();
    assert_eq!(default_cfg.upstreams["magpie"].api_key, None);

    let cfg = Config::load(&write_tmp(
        "upstream-with-key.toml",
        &config_with_upstream(r#"api_key = "gw-secret-ak""#),
    ))
    .unwrap();
    assert_eq!(
        cfg.upstreams["magpie"].api_key.as_deref(),
        Some("gw-secret-ak")
    );
}

#[test]
fn upstream_auth_rejects_invalid_values_without_leaking_secret() {
    let cases = [
        (r#"api_key = """#, "api_key"),
        (r#"api_key = "bad\nkey-secret""#, "api_key"),
        (r#"headers = { "bad header" = "value-secret" }"#, "headers"),
        (
            r#"headers = { "Authorization" = "bad\nvalue-secret" }"#,
            "headers",
        ),
    ];
    for (index, (extra, expected)) in cases.iter().enumerate() {
        let path = write_tmp(
            &format!("upstream-bad-auth-{index}.toml"),
            &config_with_upstream(extra),
        );
        let error = Config::load(&path).unwrap_err().to_string();
        assert!(error.contains(expected), "{extra}: {error}");
        assert!(!error.contains("secret"), "error leaked secret: {error}");
    }
}

#[test]
fn upstream_supports_websockets_defaults_false_and_parses() {
    let default_cfg = Config::load(&write_tmp(
        "upstream-websocket-default.toml",
        &config_with_upstream(""),
    ))
    .unwrap();
    assert!(!default_cfg.upstreams["magpie"].supports_websockets);

    let cfg = Config::load(&write_tmp(
        "upstream-websocket-true.toml",
        &config_with_upstream("supports_websockets = true"),
    ))
    .unwrap();
    assert!(cfg.upstreams["magpie"].supports_websockets);
}

#[test]
fn codex_catalog_defaults_enabled_and_configurable() {
    let default_cfg: Config = toml::from_str(
        r#"
[upstreams.magpie]
base_url = "http://127.0.0.1:3425"

[[routes]]
name = "models"
match = { path_prefix = "/v1/models" }
action = "passthrough"
upstream = "magpie"
"#,
    )
    .unwrap();
    assert!(default_cfg.codex_catalog_inject);
    assert_eq!(default_cfg.codex_catalog_model, "codex-auto-review");

    let config: Config = toml::from_str(
        r#"
codex_catalog_inject = false
codex_catalog_model = "my-reviewer"

[upstreams.magpie]
base_url = "http://127.0.0.1:3425"

[[routes]]
name = "models"
match = { path_prefix = "/v1/models" }
action = "passthrough"
upstream = "magpie"
"#,
    )
    .unwrap();
    assert!(!config.codex_catalog_inject);
    assert_eq!(config.codex_catalog_model, "my-reviewer");
}

#[test]
fn codex_catalog_config_load_and_validation() {
    let dir = std::env::temp_dir().join(format!(
        "oxa-guard-codex-catalog-config-{}",
        std::process::id()
    ));
    std::fs::create_dir_all(&dir).unwrap();

    let good_path = dir.join("good.toml");
    std::fs::write(
        &good_path,
        r#"
codex_catalog_inject = true
codex_catalog_model = "custom-review-model"

[upstreams.magpie]
base_url = "http://127.0.0.1:3425"

[[routes]]
name = "models"
match = { path_prefix = "/v1/models" }
action = "passthrough"
upstream = "magpie"
"#,
    )
    .unwrap();
    let loaded = Config::load(&good_path).unwrap();
    assert!(loaded.codex_catalog_inject);
    assert_eq!(loaded.codex_catalog_model, "custom-review-model");
    assert!(
        loaded.ignored_fields.is_empty(),
        "unexpected ignored: {:?}",
        loaded.ignored_fields
    );

    let bad_path = dir.join("bad.toml");
    std::fs::write(
        &bad_path,
        r#"
codex_catalog_model = "   "

[upstreams.magpie]
base_url = "http://127.0.0.1:3425"

[[routes]]
name = "models"
match = { path_prefix = "/v1/models" }
action = "passthrough"
upstream = "magpie"
"#,
    )
    .unwrap();
    assert!(Config::load(&bad_path).is_err());

    let override_path = dir.join("override.toml");
    std::fs::write(
        &override_path,
        r#"
codex_catalog_policy_template = "custom template"
codex_catalog_node_repl_policy = "custom node policy"

[upstreams.magpie]
base_url = "http://127.0.0.1:3425"

[[routes]]
name = "models"
match = { path_prefix = "/v1/models" }
action = "passthrough"
upstream = "magpie"
"#,
    )
    .unwrap();
    let loaded = Config::load(&override_path).unwrap();
    assert_eq!(
        loaded.codex_catalog_policy_template.as_deref(),
        Some("custom template")
    );
    assert_eq!(
        loaded.codex_catalog_node_repl_policy.as_deref(),
        Some("custom node policy")
    );
    assert!(loaded.ignored_fields.is_empty());

    let bad_tpl_path = dir.join("bad-tpl.toml");
    std::fs::write(
        &bad_tpl_path,
        r#"
codex_catalog_policy_template = "   "

[upstreams.magpie]
base_url = "http://127.0.0.1:3425"

[[routes]]
name = "models"
match = { path_prefix = "/v1/models" }
action = "passthrough"
upstream = "magpie"
"#,
    )
    .unwrap();
    assert!(Config::load(&bad_tpl_path).is_err());

    std::fs::remove_dir_all(&dir).unwrap();
}

#[test]
fn codex_catalog_reviewer_policy_and_route_validation() {
    fn parse_with(extra_top: &str, reviewer_route: &str) -> Config {
        let text = format!(
            r#"{extra_top}
[upstreams.magpie]
base_url = "http://127.0.0.1:3425"
[guards.codex_review]
model = "gpt-luna"
[[routes]]
name = "models"
match = {{ path_prefix = "/v1/models" }}
action = "passthrough"
upstream = "magpie"
{reviewer_route}
"#
        );
        toml::from_str(&text).unwrap()
    }

    let default_cfg = parse_with("", "");
    assert_eq!(default_cfg.codex_catalog_reviewer_policy, "gateway");
    default_cfg.validate().unwrap();

    let upstream_policy = parse_with("codex_catalog_reviewer_policy = \"upstream\"", "");
    assert_eq!(upstream_policy.codex_catalog_reviewer_policy, "upstream");
    upstream_policy.validate().unwrap();

    let bad_policy = parse_with("codex_catalog_reviewer_policy = \"bogus\"", "");
    assert!(bad_policy.validate().is_err());

    let unmatched = r#"
[[routes]]
name = "review"
match = { model = ["codex-auto-review"] }
action = "guard"
guard = "codex_review"
upstream = "magpie"
"#;
    let custom = parse_with("codex_catalog_model = \"custom/reviewer\"", unmatched);
    assert!(custom.validate().is_err());

    let matched = r#"
[[routes]]
name = "review"
match = { model = ["codex-auto-review", "custom/reviewer"] }
action = "guard"
guard = "codex_review"
upstream = "magpie"
"#;
    let custom_ok = parse_with("codex_catalog_model = \"custom/reviewer\"", matched);
    custom_ok.validate().unwrap();

    let custom_upstream_policy = parse_with(
        "codex_catalog_model = \"custom/reviewer\"\ncodex_catalog_reviewer_policy = \"upstream\"",
        unmatched,
    );
    assert!(custom_upstream_policy.validate().is_err());
}
