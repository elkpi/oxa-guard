use std::path::PathBuf;

use oxa_guard::config::Config;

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
fn reject_unknown_top_level_field() {
    let path = write_tmp(
        "unknown.toml",
        r#"
[server]
listen = "127.0.0.1:3426"
unknown_field = true

[upstreams.magpie]
base_url = "http://127.0.0.1:3425"

[[routes]]
name = "catch-all"
match = { path_prefix = "/" }
action = "passthrough"
upstream = "magpie"
"#,
    );
    assert!(Config::load(&path).is_err());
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
