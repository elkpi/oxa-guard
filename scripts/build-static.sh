#!/usr/bin/env bash
set -euo pipefail

TARGET="${TARGET:-aarch64-unknown-linux-musl}"

rustup target add "$TARGET"
cargo build --release --target "$TARGET"

BIN="target/$TARGET/release/oxa-guard"
file "$BIN"
if command -v ldd >/dev/null 2>&1; then
  ldd "$BIN" || true
fi
