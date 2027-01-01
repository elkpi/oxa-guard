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
