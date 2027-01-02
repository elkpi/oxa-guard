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
from pathlib import Path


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


def report(
    added: dict[str, set[int]], lcov_lines: dict[str, dict[int, int]], min_pct: float
) -> bool:
    total_coverable = 0
    total_covered = 0
    for path in sorted(added):
        if not (path.startswith("src/") and path.endswith(".rs")):
            continue
        instrumented = lcov_lines.get(path, {})
        coverable = sorted(l for l in added[path] if l in instrumented)
        covered = [l for l in coverable if instrumented[l] > 0]
        uncovered = [l for l in coverable if instrumented[l] == 0]
        total_coverable += len(coverable)
        total_covered += len(covered)
        if coverable:
            pct = round(len(covered) / len(coverable) * 100, 2)
            extra = f"  未覆盖行: {format_ranges(uncovered)}" if uncovered else ""
            print(f"  {path}: {len(covered)}/{len(coverable)} ({pct:.2f}%){extra}")

    if total_coverable == 0:
        print("增量覆盖率: 无 src/ 下可执行变更行，视为通过")
        return True

    pct = round(total_covered / total_coverable * 100, 2)
    ok = pct >= min_pct
    verdict = "PASS" if ok else "FAIL"
    print(f"合计增量覆盖率: {total_covered}/{total_coverable} = {pct:.2f}%（门槛 {min_pct:.2f}%）→ {verdict}")
    return ok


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
    args = parser.parse_args()

    repo_root = Path(
        args.repo_root
        or run(["git", "rev-parse", "--show-toplevel"], capture=True).strip()
    ).resolve()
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
    return 0 if report(added, lcov_lines, args.min) else 1


if __name__ == "__main__":
    sys.exit(main())
