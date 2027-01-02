#!/usr/bin/env python3
"""Diff (incremental) line coverage for Rust using only official toolchain components.

Pipeline:
  rustc -C instrument-coverage + cargo test -> .profraw
  llvm-profdata merge -> .profdata
  llvm-cov export -format=lcov -> coverage.lcov
  intersect instrumented lines (DA) with `git diff -U0` added lines under src/
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
import urllib.error
import urllib.request
from pathlib import Path

COMMENT_MARKER = "<!-- oxa-guard-diff-coverage -->"


def run(cmd: list[str], *, env: dict[str, str] | None = None, capture: bool = False) -> str:
    result = subprocess.run(
        cmd,
        env=env,
        stdout=subprocess.PIPE if capture else None,
        stderr=subprocess.PIPE if capture else None,
        text=True,
        timeout=1200,
    )
    if result.returncode != 0:
        detail = (result.stderr or "")[-4000:] if capture else ""
        raise SystemExit(f"command failed ({result.returncode}): {' '.join(cmd)}\n{detail}")
    return result.stdout if capture else ""


def cargo_no_run_json(env: dict[str, str]) -> str:
    # Stream compiler diagnostics live via rendered messages; capture stdout JSON only.
    proc = subprocess.Popen(
        ["cargo", "test", "--locked", "--no-run", "--message-format=json"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=None,
        text=True,
    )
    assert proc.stdout is not None
    raw_lines: list[str] = []
    try:
        for line in proc.stdout:
            raw_lines.append(line)
            try:
                msg = json.loads(line)
            except json.JSONDecodeError:
                continue
            if msg.get("reason") == "compiler-message":
                rendered = (msg.get("message") or {}).get("rendered")
                if rendered:
                    sys.stderr.write(rendered)
                    sys.stderr.flush()
        rc = proc.wait(timeout=1200)
    finally:
        if proc.poll() is None:
            proc.kill()
    if rc != 0:
        raise SystemExit(f"cargo test --no-run failed ({rc})")
    return "".join(raw_lines)


def find_llvm_tools() -> tuple[str, str]:
    sysroot = Path(run(["rustc", "--print", "sysroot"], capture=True).strip())
    host = ""
    for line in run(["rustc", "-vV"], capture=True).splitlines():
        if line.startswith("host:"):
            host = line.split(":", 1)[1].strip()
    bin_dir = sysroot / "lib" / "rustlib" / host / "bin"
    llvm_cov = bin_dir / "llvm-cov"
    llvm_profdata = bin_dir / "llvm-profdata"
    if not llvm_cov.is_file() or not llvm_profdata.is_file():
        raise SystemExit(
            f"missing llvm-tools at {bin_dir}; run: rustup component add llvm-tools-preview"
        )
    return str(llvm_cov), str(llvm_profdata)


def collect_executables_and_test(repo_root: Path, env: dict[str, str]) -> list[str]:
    output = cargo_no_run_json(env)
    executables: list[str] = []
    seen: set[str] = set()
    for line in output.splitlines():
        try:
            msg = json.loads(line)
        except json.JSONDecodeError:
            continue
        if msg.get("reason") != "compiler-artifact":
            continue
        profile = msg.get("profile") or {}
        exe = msg.get("executable")
        if exe and profile.get("test") and exe not in seen:
            seen.add(exe)
            executables.append(exe)

    if not executables:
        raise SystemExit("cargo produced no test executables")

    # Run tests inheriting stdio so failures are immediately visible.
    result = subprocess.run(
        ["cargo", "test", "--locked"], cwd=repo_root, env=env, timeout=1200
    )
    if result.returncode != 0:
        raise SystemExit(f"cargo test failed with exit code {result.returncode}")
    return executables


def generate_lcov(
    llvm_cov: str,
    llvm_profdata: str,
    profile_dir: Path,
    executables: list[str],
    lcov_path: Path,
) -> Path:
    profdata = profile_dir / "merged.profdata"
    run([llvm_profdata, "merge", "-sparse", str(profile_dir), "-o", str(profdata)])

    ignore_regex = r"(\.cargo/registry|\.rustup/toolchains|(^|/)(tests|target)/)"
    cmd = [
        llvm_cov,
        "export",
        "-format=lcov",
        f"-instr-profile={profdata}",
        f"-ignore-filename-regex={ignore_regex}",
        executables[0],
    ]
    for extra in executables[1:]:
        cmd.extend(["-object", extra])
    lcov_text = run(cmd, capture=True)
    lcov_path.parent.mkdir(parents=True, exist_ok=True)
    lcov_path.write_text(lcov_text, encoding="utf-8")
    return lcov_path


def parse_added_lines(repo_root: Path, base_ref: str) -> tuple[dict[str, set[int]], str]:
    proc = subprocess.run(
        ["git", "merge-base", base_ref, "HEAD"],
        cwd=repo_root,
        capture_output=True,
        text=True,
    )
    merge_base = proc.stdout.strip() if proc.returncode == 0 and proc.stdout.strip() else base_ref

    diff = run(
        ["git", "diff", "--unified=0", "--no-color", "--diff-filter=d", merge_base, "--"],
        env={**os.environ, "LC_ALL": "C"},
        capture=True,
    )
    added: dict[str, set[int]] = {}
    current: str | None = None
    hunk_re = re.compile(r"^@@ -\d+(?:,\d+)? \+(\d+)(?:,(\d+))? @@")
    for line in diff.splitlines():
        if line.startswith("+++ b/"):
            current = line[len("+++ b/") :]
            added.setdefault(current, set())
        elif line.startswith("+++ "):
            current = None
        elif current is not None:
            m = hunk_re.match(line)
            if m:
                start = int(m.group(1))
                count = int(m.group(2)) if m.group(2) is not None else 1
                if count > 0:
                    added[current].update(range(start, start + count))
    return added, merge_base


def parse_lcov(lcov_path: Path, repo_root: Path) -> dict[str, dict[int, int]]:
    result: dict[str, dict[int, int]] = {}
    current_rel: str | None = None
    current_lines: dict[int, int] = {}

    def flush() -> None:
        nonlocal current_rel, current_lines
        if current_rel is not None:
            target = result.setdefault(current_rel, {})
            for line_no, hits in current_lines.items():
                target[line_no] = target.get(line_no, 0) + hits
        current_rel = None
        current_lines = {}

    for raw in lcov_path.read_text(encoding="utf-8").splitlines():
        if raw.startswith("SF:"):
            flush()
            sf = raw[3:].strip()
            p = Path(sf)
            if not p.is_absolute():
                p = repo_root / p
            try:
                rel = p.resolve().relative_to(repo_root).as_posix()
            except (ValueError, OSError):
                rel = sf
            current_rel = rel
            current_lines = {}
        elif current_rel is not None and raw.startswith("DA:"):
            parts = raw[3:].strip().split(",")
            if len(parts) >= 2:
                try:
                    line_no, hits = int(parts[0]), int(parts[1])
                except ValueError:
                    continue
                current_lines[line_no] = current_lines.get(line_no, 0) + hits
        elif raw == "end_of_record":
            flush()
    flush()
    return result


def format_ranges(lines: list[int]) -> str:
    if not lines:
        return ""
    ranges: list[str] = []
    start = prev = lines[0]
    for n in lines[1:]:
        if n == prev + 1:
            prev = n
            continue
        ranges.append(f"{start}-{prev}" if start != prev else f"{start}")
        start = prev = n
    ranges.append(f"{start}-{prev}" if start != prev else f"{start}")
    return ",".join(ranges)


def build_summary(
    added: dict[str, set[int]],
    lcov_lines: dict[str, dict[int, int]],
    min_pct: float,
    base_ref: str,
    merge_base: str,
) -> dict:
    files: list[dict] = []
    total_coverable = 0
    total_covered = 0
    for path in sorted(added):
        if not (path.startswith("src/") and path.endswith(".rs")):
            continue
        instrumented = lcov_lines.get(path, {})
        coverable = sorted(l for l in added[path] if l in instrumented)
        if not coverable:
            continue
        covered = [l for l in coverable if instrumented[l] > 0]
        uncovered = [l for l in coverable if instrumented[l] == 0]
        pct = round(len(covered) / len(coverable) * 100, 2)
        total_coverable += len(coverable)
        total_covered += len(covered)
        files.append(
            {
                "path": path,
                "covered": len(covered),
                "coverable": len(coverable),
                "pct": pct,
                "uncovered_ranges": format_ranges(uncovered),
            }
        )

    pct = round(total_covered / total_coverable * 100, 2) if total_coverable else 0.0
    no_lines = total_coverable == 0
    ok = True if no_lines else pct >= min_pct
    return {
        "base": base_ref,
        "merge_base": merge_base,
        "min_pct": min_pct,
        "total_covered": total_covered,
        "total_coverable": total_coverable,
        "pct": pct,
        "no_lines": no_lines,
        "ok": ok,
        "files": files,
    }


def render_markdown(summary: dict, run_url: str = "") -> str:
    lines = [COMMENT_MARKER, "## 增量单测覆盖率", ""]
    if summary["no_lines"]:
        lines.append("- 本次改动没有 `src/` 下可执行变更行，视为 **PASS** ✅")
    else:
        icon = "✅" if summary["ok"] else "❌"
        verdict = "通过" if summary["ok"] else "未达标"
        lines.append(
            f"- **合计覆盖率：{summary['pct']:.2f}%（{summary['total_covered']}/{summary['total_coverable']}）**"
            f"　|　门槛：{summary['min_pct']:.2f}%　|　结果：{icon} {verdict}"
        )
    link = f"　·　[查看运行详情]({run_url})" if run_url else ""
    lines.append(
        f"- 对比基准：`{summary['base']}`（merge-base `{summary['merge_base'][:8]}`）{link}"
    )
    lines.append("")
    if summary["files"]:
        lines.append("| 文件 | 覆盖行 / 可执行变更行 | 覆盖率 | 未覆盖行 |")
        lines.append("|---|---:|---:|---|")
        for f in summary["files"]:
            uncovered = f"`{f['uncovered_ranges']}`" if f["uncovered_ranges"] else "-"
            lines.append(
                f"| `{f['path']}` | {f['covered']}/{f['coverable']} | {f['pct']:.2f}% | {uncovered} |"
            )
        lines.append("")
    return "\n".join(lines)


def status_description(summary: dict) -> str:
    if summary["no_lines"]:
        return "增量覆盖率：无 src/ 可执行变更行（通过）"
    return (
        f"增量覆盖率 {summary['pct']:.2f}%（{summary['total_covered']}/{summary['total_coverable']}），"
        f"门槛 {summary['min_pct']:.2f}%"
    )


def print_text_summary(summary: dict) -> None:
    for f in summary["files"]:
        extra = f"  未覆盖行: {f['uncovered_ranges']}" if f["uncovered_ranges"] else ""
        print(f"  {f['path']}: {f['covered']}/{f['coverable']} ({f['pct']:.2f}%){extra}")
    if summary["no_lines"]:
        print("增量覆盖率: 无 src/ 下可执行变更行，视为通过")
    else:
        verdict = "PASS" if summary["ok"] else "FAIL"
        print(
            f"合计增量覆盖率: {summary['total_covered']}/{summary['total_coverable']} = "
            f"{summary['pct']:.2f}%（门槛 {summary['min_pct']:.2f}%）→ {verdict}"
        )


def github_api(method: str, url: str, token: str, payload: dict | None = None):
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    req = urllib.request.Request(url, data=data, method=method)
    req.add_header("Authorization", f"Bearer {token}")
    req.add_header("Accept", "application/vnd.github+json")
    req.add_header("X-GitHub-Api-Version", "2022-11-28")
    req.add_header("Content-Type", "application/json")
    with urllib.request.urlopen(req, timeout=30) as resp:
        body = resp.read().decode("utf-8")
        return json.loads(body) if body else {}


def publish_github_report(summary: dict) -> None:
    token = os.environ.get("GITHUB_TOKEN", "")
    repo = os.environ.get("GITHUB_REPOSITORY", "")
    if not token or not repo:
        print("未设置 GITHUB_TOKEN / GITHUB_REPOSITORY，跳过 PR 评论与状态上报")
        return

    api_base = os.environ.get("GITHUB_API_URL", "https://api.github.com").rstrip("/")
    event_name = os.environ.get("GITHUB_EVENT_NAME", "")
    event: dict = {}
    event_path = os.environ.get("GITHUB_EVENT_PATH", "")
    if event_path and os.path.exists(event_path):
        try:
            event = json.loads(Path(event_path).read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            event = {}

    run_id = os.environ.get("GITHUB_RUN_ID", "")
    server_url = os.environ.get("GITHUB_SERVER_URL", "https://github.com")
    run_url = f"{server_url}/{repo}/actions/runs/{run_id}" if run_id else ""

    head_sha = (
        (event.get("pull_request") or {}).get("head", {}).get("sha")
        or event.get("after")
        or run(["git", "rev-parse", "HEAD"], capture=True).strip()
    )

    try:
        if event_name == "pull_request":
            pr_number = (event.get("pull_request") or {}).get("number")
            if pr_number:
                md = render_markdown(summary, run_url)
                comments = github_api(
                    "GET",
                    f"{api_base}/repos/{repo}/issues/{pr_number}/comments?per_page=100",
                    token,
                )
                existing = next(
                    (c for c in comments if COMMENT_MARKER in (c.get("body") or "")),
                    None,
                )
                if existing:
                    github_api(
                        "PATCH",
                        f"{api_base}/repos/{repo}/issues/comments/{existing['id']}",
                        token,
                        {"body": md},
                    )
                else:
                    github_api(
                        "POST",
                        f"{api_base}/repos/{repo}/issues/{pr_number}/comments",
                        token,
                        {"body": md},
                    )
                print(f"PR #{pr_number} 覆盖率评论已更新")

        desc = status_description(summary)[:140]
        github_api(
            "POST",
            f"{api_base}/repos/{repo}/statuses/{head_sha}",
            token,
            {
                "context": "diff-coverage-report",
                "state": "success" if summary["ok"] else "failure",
                "description": desc,
                "target_url": run_url or None,
            },
        )
        print(f"Commit status 已上报: {desc}")
    except (urllib.error.URLError, urllib.error.HTTPError, OSError, KeyError) as exc:
        # Publishing must never mask the real coverage/test gate result (e.g. read-only token on fork PRs).
        print(f"WARNING: 上报覆盖率到 PR 失败（不影响测试结果判定）: {exc}", file=sys.stderr)


def main() -> int:
    parser = argparse.ArgumentParser(description="Rust diff (incremental) line coverage")
    parser.add_argument("base_pos", nargs="?", default=None, help="base ref (positional)")
    parser.add_argument("--repo-root", default=None)
    parser.add_argument("--base", default=None, help="base commit/ref (overrides positional)")
    parser.add_argument(
        "--min",
        type=float,
        default=float(os.environ.get("COVERAGE_MIN", "80")),
        help="minimum diff coverage percent (default 80, 0 = report only)",
    )
    parser.add_argument(
        "--no-clean",
        action="store_true",
        default=os.environ.get("COVERAGE_NO_CLEAN") == "1",
        help="merge with previous .profraw runs instead of cleaning them first",
    )
    parser.add_argument("--lcov", default=None, help="use an existing LCOV file without running tests")
    parser.add_argument(
        "--publish",
        action="store_true",
        help="only publish an existing report.json to GitHub PR comment / commit status",
    )
    parser.add_argument(
        "--report-json",
        default=None,
        help="path to report.json (default <repo>/target/coverage/report.json)",
    )
    args = parser.parse_args()

    repo_root = Path(
        args.repo_root
        or run(["git", "rev-parse", "--show-toplevel"], capture=True).strip()
    ).resolve()
    report_json_path = Path(args.report_json) if args.report_json else repo_root / "target/coverage/report.json"

    if args.publish:
        if not report_json_path.is_file():
            print(f"未找到 {report_json_path}（测试或构建阶段已提前失败），跳过上报")
            return 0
        summary = json.loads(report_json_path.read_text(encoding="utf-8"))
        publish_github_report(summary)
        return 0

    base_ref = (
        args.base
        or args.base_pos
        or os.environ.get("COVERAGE_BASE")
        or "HEAD"
    )

    lcov_path = Path(args.lcov) if args.lcov else repo_root / "target/coverage/coverage.lcov"
    if not args.lcov:
        llvm_cov, llvm_profdata = find_llvm_tools()
        target_dir = Path(
            os.environ.get("COVERAGE_TARGET_DIR", str(repo_root / "target/coverage"))
        ).resolve()
        profile_dir = target_dir / "profraw"
        profile_dir.mkdir(parents=True, exist_ok=True)
        if not args.no_clean:
            for old in profile_dir.glob("*.profraw"):
                old.unlink()

        env = os.environ.copy()
        env["CARGO_TARGET_DIR"] = str(target_dir)
        env["LLVM_PROFILE_FILE"] = str(profile_dir / "%p-%m.profraw")
        # Keep coverage binaries small (LLVM covmap carries line tables, not DWARF)
        # and avoid per-binary incremental caches.
        env.setdefault("CARGO_INCREMENTAL", "0")
        env.setdefault("CARGO_PROFILE_DEV_DEBUG", "0")
        rustflags = env.get("RUSTFLAGS", "")
        if "-C instrument-coverage" not in rustflags:
            env["RUSTFLAGS"] = f"{rustflags} -C instrument-coverage".strip()

        executables = collect_executables_and_test(repo_root, env)
        generate_lcov(
            llvm_cov, llvm_profdata, profile_dir, executables, lcov_path
        )
        print(f"LCOV 已输出: {lcov_path}")

    added, merge_base = parse_added_lines(repo_root, base_ref)
    lcov_lines = parse_lcov(lcov_path, repo_root)
    print(f"增量范围: {base_ref} (merge-base {merge_base[:12]}) 到当前工作区")

    summary = build_summary(added, lcov_lines, args.min, base_ref, merge_base)
    report_json_path.parent.mkdir(parents=True, exist_ok=True)
    report_json_path.write_text(
        json.dumps(summary, ensure_ascii=False, indent=2) + "\n", encoding="utf-8"
    )
    run_id = os.environ.get("GITHUB_RUN_ID", "")
    server_url = os.environ.get("GITHUB_SERVER_URL", "https://github.com")
    repo_slug = os.environ.get("GITHUB_REPOSITORY", "")
    run_url = f"{server_url}/{repo_slug}/actions/runs/{run_id}" if (run_id and repo_slug) else ""
    md = render_markdown(summary, run_url)
    report_json_path.with_suffix(".md").write_text(md, encoding="utf-8")

    step_summary = os.environ.get("GITHUB_STEP_SUMMARY", "")
    if step_summary:
        with open(step_summary, "a", encoding="utf-8") as fh:
            fh.write(md)

    print_text_summary(summary)
    return 0 if summary["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
