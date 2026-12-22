#!/usr/bin/env bash
# Fast repository hygiene check:
#   1. Forbidden hot-path patterns (Mutex, RwLock, std::fs, eprintln!) in
#      reactor/src/, laneio/src/, shinkansen/src/ (excluding #[cfg(test)] / tests).
#   2. Non-ASCII bytes in .rs, .md, and .sh files.
#   3. File-size warnings (non-fatal) for .rs files over 1,500 lines.
#   4. Zero checked-in generated `*_capnp.rs` files.
set -euo pipefail

repo_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_root"

python3 - <<'PY'
import os
import re
import subprocess
import sys

def tracked_files():
    out = subprocess.check_output(["git", "ls-files"], text=True)
    return [line for line in out.splitlines() if line and os.path.isfile(line)]

def is_test_path(path):
    parts = path.split("/")
    if "tests" in parts or "examples" in parts:
        return True
    base = parts[-1]
    return base == "tests.rs" or base.endswith("_test.rs")

def strip_cfg_test_tail(lines):
    """Yield (lineno, text) for non-test lines, stopping at #[cfg(test)]."""
    result = []
    for idx, line in enumerate(lines, start=1):
        stripped = line.strip()
        if stripped.startswith("#[cfg(test)]"):
            break
        result.append((idx, line))
    return result

hot_dirs = (
    "reactor/src/",
    "laneio/src/",
    "shinkansen/src/",
    "blocks/cache/src/",
    "blocks/mdb/src/",
    "diskio/src/extent_alloc.rs",
    "diskio/src/unit_manager.rs",
    "diskio/src/device/buf.rs",
    "diskio/src/sharded_extent/ops_async.rs",
    "diskio/src/sharded_extent/flush.rs",
    "snode/src/lane.rs",
    "snode/src/extent_fs.rs",
    "snode/src/pool_table.rs",
)
forbidden_re = re.compile(r"\b(Mutex|RwLock|std::fs|eprintln!)\b")
comment_re = re.compile(r"^\s*(//|/\*|\*)")

hot_violations = []
non_ascii_violations = []
size_warnings = []
capnp_rs_violations = []

for path in tracked_files():
    # 0. Reject checked-in generated Cap'n Proto Rust bindings.
    if path.endswith("_capnp.rs"):
        capnp_rs_violations.append(path)

    # 1. Check non-ASCII bytes in .rs / .md / .sh files.
    if path.endswith((".rs", ".md", ".sh")):
        try:
            with open(path, "rb") as f:
                raw = f.read()
        except OSError:
            continue
        for lineno, bline in enumerate(raw.splitlines(), start=1):
            if any(b > 127 for b in bline):
                non_ascii_violations.append((path, lineno))
                break

    # 2. Check file size warnings for .rs files > 1,500 lines.
    if path.endswith(".rs"):
        line_count = raw.count(b"\n")
        if raw and not raw.endswith(b"\n"):
            line_count += 1
        if line_count > 1500:
            size_warnings.append((line_count, path))

    # 3. Check forbidden hot-path patterns in reactor/src, laneio/src, shinkansen/src.
    if path.endswith(".rs") and path.startswith(hot_dirs) and not is_test_path(path):
        text = raw.decode("utf-8", errors="replace")
        for lineno, line in strip_cfg_test_tail(text.splitlines()):
            if comment_re.match(line):
                continue
            code = line.split("//", 1)[0]
            m = forbidden_re.search(code)
            if m:
                hot_violations.append((path, lineno, m.group(1), line.strip()))

failed = False

if hot_violations:
    print(f"HOT-PATH VIOLATIONS ({len(hot_violations)}):")
    for path, lineno, sym, snippet in hot_violations:
        print(f"  {path}:{lineno}: [{sym}] {snippet}")
    failed = True
else:
    print("hot-path check: OK (no Mutex/RwLock/std::fs/eprintln! in reactor/laneio/shinkansen non-test src)")

if non_ascii_violations:
    print(f"NON-ASCII VIOLATIONS ({len(non_ascii_violations)}):")
    for path, lineno in non_ascii_violations:
        print(f"  {path}:{lineno}")
    failed = True
else:
    print("ascii check: OK (no non-ASCII bytes in tracked .rs/.md/.sh files)")

if capnp_rs_violations:
    print(f"CAPNP GENERATED FILE VIOLATIONS ({len(capnp_rs_violations)}):")
    for path in capnp_rs_violations:
        print(f"  {path}")
    failed = True
else:
    print("capnp check: OK (no tracked *_capnp.rs files)")

if size_warnings:
    size_warnings.sort(reverse=True)
    print(f"SIZE WARNINGS ({len(size_warnings)} .rs files > 1500 lines, non-fatal):")
    for count, path in size_warnings:
        print(f"  {count:5d}  {path}")
else:
    print("size check: OK (no .rs files > 1500 lines)")

sys.exit(1 if failed else 0)
PY
