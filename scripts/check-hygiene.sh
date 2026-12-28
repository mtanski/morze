#!/usr/bin/env bash
# Fast repository hygiene check:
#   1. Forbidden hot-path patterns (Mutex, RwLock, std::fs, eprintln!) in
#      hot-path non-test sources (reactor, laneio, shinkansen, blocks,
#      diskio, snode, lfsnode, and dbnode lane paths).
#   2. Non-ASCII bytes and CRLF line endings in .rs, .md, .sh, .yml, .yaml,
#      and justfile.
#   3. File-size check: fatal for non-test .rs files over 1,500 lines;
#      advisory (non-fatal) for test/example .rs files over 1,500 lines.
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

def strip_cfg_test_items(lines):
    """Yield (lineno, text) for non-test lines, skipping #[cfg(test)] items."""
    result = []
    skip_pending = False
    skip_brace_depth = 0
    for idx, line in enumerate(lines, start=1):
        code = line.split("//", 1)[0]
        stripped = code.strip()
        if skip_brace_depth > 0:
            skip_brace_depth += code.count("{") - code.count("}")
            if skip_brace_depth < 0:
                skip_brace_depth = 0
            continue
        if skip_pending:
            if not stripped or stripped.startswith("#["):
                continue
            opens = code.count("{")
            closes = code.count("}")
            if opens > closes:
                skip_brace_depth = opens - closes
                skip_pending = False
                continue
            if ";" in code or opens > 0:
                skip_pending = False
                continue
            continue
        if stripped.startswith("#[cfg(test)]"):
            # Handle inline `#[cfg(test)] item` on the same line as well.
            rest = stripped[len("#[cfg(test)]"):].strip()
            if rest:
                opens = rest.count("{")
                closes = rest.count("}")
                if opens > closes:
                    skip_brace_depth = opens - closes
                elif ";" not in rest and opens == 0:
                    skip_pending = True
            else:
                skip_pending = True
            continue
        result.append((idx, line))
    return result

hot_dirs = (
    "reactor/src/",
    "laneio/src/",
    "shinkansen/src/",
    "blocks/auth/src/",
    "blocks/cache/src/",
    "blocks/ec/src/",
    "blocks/log/src/",
    "blocks/lsm/src/",
    "blocks/mdb/src/",
    "diskio/src/extent_alloc.rs",
    "diskio/src/unit_manager.rs",
    "diskio/src/device/buf.rs",
    "diskio/src/sharded_extent/ops_async.rs",
    "diskio/src/sharded_extent/flush.rs",
    "snode/src/lane.rs",
    "snode/src/cluster_caps.rs",
    "snode/src/extent_fs.rs",
    "snode/src/pool_table.rs",
    "snode/src/pool_pg_ops.rs",
    "snode/src/rdma_lane/",
    "lfsnode/src/server/lane.rs",
    "lfsnode/src/server/lane_dispatch.rs",
    "lfsnode/src/server/fibers.rs",
    "db/crates/dbnode/src/lane/",
    "db/crates/dbnode/src/server/lane_loop.rs",
    "db/crates/dbnode/src/server/lane_ops.rs",
    "db/crates/dbnode/src/server/lane_completions.rs",
    "db/crates/dbnode/src/server/lane_coord.rs",
    "db/crates/dbnode/src/server/lane_ddl_drain.rs",
)
no_lock_dirs = (
    "reactor/src/",
    "laneio/src/",
    "shinkansen/src/",
    "diskio/src/",
    "snode/src/",
    "lfsnode/src/",
    "blocks/logging/src/",
    "cnode/src/",
    "rnode/src/",
    "db/crates/dbnode/src/",
)
no_lock_exclude = (
    "snode/src/bin/bench/",
    "db/crates/dbnode/src/backend_mem.rs",
)
forbidden_re = re.compile(r"\b(Mutex|RwLock|std::fs|eprintln!)\b")
lock_re = re.compile(r"\b(Mutex|RwLock|Condvar)\b")
comment_re = re.compile(r"^\s*(//|/\*|\*)")

hot_violations = []
non_ascii_violations = []
crlf_violations = []
size_violations = []
test_size_notes = []
capnp_rs_violations = []

for path in tracked_files():
    # 0. Reject checked-in generated Cap'n Proto Rust bindings.
    if path.endswith("_capnp.rs"):
        capnp_rs_violations.append(path)

    # 1. Check non-ASCII bytes and CRLF in text source/config/doc files.
    raw = None
    is_text_checked = (
        path.endswith((".rs", ".md", ".sh", ".yml", ".yaml"))
        or os.path.basename(path) == "justfile"
    )
    if is_text_checked:
        try:
            with open(path, "rb") as f:
                raw = f.read()
        except OSError:
            continue
        if b"\r" in raw:
            crlf_violations.append(path)
        for lineno, bline in enumerate(raw.splitlines(), start=1):
            if any(b > 127 for b in bline):
                non_ascii_violations.append((path, lineno))
                break

    # 2. Check file sizes: fatal for non-test .rs files > 1,500 lines.
    if path.endswith(".rs") and raw is not None:
        line_count = raw.count(b"\n")
        if raw and not raw.endswith(b"\n"):
            line_count += 1
        if line_count > 1500:
            if is_test_path(path):
                test_size_notes.append((line_count, path))
            else:
                size_violations.append((line_count, path))

    # 3. Check forbidden hot-path patterns in hot-path non-test src.
    if path.endswith(".rs") and raw is not None and not is_test_path(path):
        in_hot = path.startswith(hot_dirs)
        in_no_lock = path.startswith(no_lock_dirs) and not path.startswith(no_lock_exclude)
        if in_hot or in_no_lock:
            text = raw.decode("utf-8", errors="replace")
            for lineno, line in strip_cfg_test_items(text.splitlines()):
                if comment_re.match(line):
                    continue
                code = line.split("//", 1)[0]
                if in_hot:
                    m = forbidden_re.search(code)
                    if m:
                        hot_violations.append((path, lineno, m.group(1), line.strip()))
                elif in_no_lock:
                    m = lock_re.search(code)
                    if m:
                        hot_violations.append((path, lineno, m.group(1), line.strip()))

failed = False

if hot_violations:
    print(f"HOT-PATH VIOLATIONS ({len(hot_violations)}):")
    for path, lineno, sym, snippet in hot_violations:
        print(f"  {path}:{lineno}: [{sym}] {snippet}")
    failed = True
else:
    print("hot-path check: OK (no Mutex/RwLock/std::fs/eprintln! in hot-path non-test src)")

if non_ascii_violations:
    print(f"NON-ASCII VIOLATIONS ({len(non_ascii_violations)}):")
    for path, lineno in non_ascii_violations:
        print(f"  {path}:{lineno}")
    failed = True
else:
    print("ascii check: OK (no non-ASCII bytes in tracked .rs/.md/.sh/.yml/.yaml/justfile)")

if crlf_violations:
    print(f"CRLF VIOLATIONS ({len(crlf_violations)}):")
    for path in crlf_violations:
        print(f"  {path}")
    failed = True
else:
    print("lf check: OK (no CR bytes in tracked .rs/.md/.sh/.yml/.yaml/justfile)")

if capnp_rs_violations:
    print(f"CAPNP GENERATED FILE VIOLATIONS ({len(capnp_rs_violations)}):")
    for path in capnp_rs_violations:
        print(f"  {path}")
    failed = True
else:
    print("capnp check: OK (no tracked *_capnp.rs files)")

if size_violations:
    size_violations.sort(reverse=True)
    print(f"SIZE VIOLATIONS ({len(size_violations)} non-test .rs files > 1500 lines):")
    for count, path in size_violations:
        print(f"  {count:5d}  {path}")
    failed = True
else:
    print("size check: OK (no non-test .rs files > 1500 lines)")

if test_size_notes:
    test_size_notes.sort(reverse=True)
    print(f"TEST SIZE NOTES ({len(test_size_notes)} test/example .rs files > 1500 lines, non-fatal):")
    for count, path in test_size_notes:
        print(f"  {count:5d}  {path}")

sys.exit(1 if failed else 0)
PY
