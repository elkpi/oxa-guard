#!/usr/bin/env bash
# 增量（diff）代码覆盖率：只统计 src/ 下相对基准 commit 变更的可执行行。
# 仅依赖 Rust 官方工具链（rustc -C instrument-coverage + rustup llvm-tools-preview），无需第三方 crate。
#
# 用法：
#   ./scripts/diff-coverage.sh [BASE_REF]
#
# 环境变量 / 参数：
#   BASE_REF / COVERAGE_BASE  基准 commit 或分支（默认 HEAD，统计未提交改动；传 origin/main 时用 merge-base 统计整个分支增量）
#   COVERAGE_MIN             最低增量覆盖率百分比（默认 80；设为 0 仅报告不拦截）
#   COVERAGE_NO_CLEAN        设为 1 时保留上一轮 .profraw，合并累计多轮测试覆盖率
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
exec python3 "$ROOT/scripts/diff_coverage.py" --repo-root "$ROOT" "$@"
