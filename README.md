# oxa-guard

Transparent auto-review gateway for Claude Code, Codex and DeepSeek Harness.

See [docs/specs/README.md](docs/specs/README.md) for the specification.

> Status: specification approved; implementation in progress. Target version `0.2.0-rc.1`.

## Build

```bash
cp oxa-guard.example.toml oxa-guard.toml
cargo build --release
./target/release/oxa-guard --config oxa-guard.toml
```

Static build for Linux aarch64:

```bash
./scripts/build-static.sh
```

The script targets `aarch64-unknown-linux-musl` and expects `rustup` plus a
musl linker (`musl-tools` or `cargo-zigbuild`).
