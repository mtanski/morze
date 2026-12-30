#!/usr/bin/env bash
# Fail-closed hot-path syscall gate for the real release `dbnode` binary.
#
# Pre-builds the probe test binary, spawns cnode + 3 RAM snodes + lfsnode,
# seeds pool 1 and a ShardZero catalog with shards 1 and 2, starts a 2-lane
# release `dbnode` as a direct child of `strace -f -ttt`, drives real
# shinkansen OP_MORZEDB_RPC traffic (Hello, Health, SyncRoutes, Ddl, Exec WAL
# append, Drain flush, Query, ScanRange, SkipScanPrefixes, and cold shard open)
# via the pre-built binary, and verifies zero forbidden synchronous
# data/filesystem/blocking-wait syscalls occur on any `dbnode-lane-*` thread
# during the steady-state window.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
CAPPED="$ROOT/scripts/capped.sh"

for tool in strace python3; do
    if ! command -v "$tool" >/dev/null 2>&1; then
        echo "ERROR: required tool '$tool' not found in PATH" >&2
        exit 1
    fi
done

CNODE="$TARGET/release/cnode"
SNODE="$TARGET/release/snode"
LFSNODE="$TARGET/release/lfsnode"
DBNODE="$TARGET/release/dbnode"
for bin in "$CNODE" "$SNODE" "$LFSNODE" "$DBNODE"; do
    if [[ ! -x "$bin" ]]; then
        echo "ERROR: missing executable $bin (build release binaries first)" >&2
        exit 1
    fi
done

# Pre-build the server_p0_and_failover test binary BEFORE starting strace.
PROBE_JSON="$(timeout 180 "$CAPPED" -m 6G -- cargo test --release -j 2 -p morzedb-dbnode \
    --test server_p0_and_failover --no-run --message-format=json)"
PROBE_BIN="$(python3 -c '
import json, sys
exe = None
for line in sys.stdin:
    line = line.strip()
    if not line.startswith("{"):
        continue
    try:
        msg = json.loads(line)
    except json.JSONDecodeError:
        continue
    if msg.get("reason") == "compiler-artifact" and msg.get("profile", {}).get("test"):
        target = msg.get("target", {})
        if target.get("name") == "server_p0_and_failover":
            exe = msg.get("executable")
if not exe:
    sys.exit("ERROR: failed to locate pre-built server_p0_and_failover binary")
print(exe)
' <<<"$PROBE_JSON")"

if [[ ! -x "$PROBE_BIN" ]]; then
    echo "ERROR: probe binary not executable: $PROBE_BIN" >&2
    exit 1
fi

PORT_BASE="${PORT:-19600}"
CNODE_PORT="$PORT_BASE"
LFS_PORT="$((PORT_BASE + 4))"
DB_PORT="$((PORT_BASE + 5))"
AUTH_TOKEN="dbnode-syscall-gate-token"
TENANT="syscall-tenant"

TMPDIR="$(mktemp -d /dev/shm/morze-dbnode-syscall-gate.XXXXXX)"
ANCHOR="$TMPDIR/anchor.json"
TRACE="$TMPDIR/dbnode.strace"
DB_LOG="$TMPDIR/dbnode.log"
LFS_LOG="$TMPDIR/lfsnode.log"
CNODE_LOG="$TMPDIR/cnode.log"
PIDS=()

collect_tree_pids() {
    local pid="$1"
    [[ -z "$pid" ]] && return
    local child
    for child in $(pgrep -P "$pid" 2>/dev/null || true); do
        collect_tree_pids "$child"
    done
    echo "$pid"
}

terminate_pids() {
    local all_pids=()
    local p desc
    for p in "$@"; do
        [[ -z "$p" ]] && continue
        while IFS= read -r desc; do
            [[ -n "$desc" ]] && all_pids+=("$desc")
        done < <(collect_tree_pids "$p")
    done
    for p in "${all_pids[@]:-}"; do
        kill -TERM "$p" 2>/dev/null || true
    done
    sleep 0.5
    for p in "${all_pids[@]:-}"; do
        kill -KILL "$p" 2>/dev/null || true
    done
}

cleanup() {
    local rc=$?
    terminate_pids "${PIDS[@]:-}"
    for pid in "${PIDS[@]:-}"; do
        if [[ -n "$pid" ]]; then
            wait "$pid" 2>/dev/null || true
        fi
    done
    rm -rf "$TMPDIR"
    return "$rc"
}
trap cleanup EXIT INT TERM

python3 - "$ANCHOR" "$CNODE_PORT" "$AUTH_TOKEN" <<'PY'
import json, sys
path, port, tok = sys.argv[1], int(sys.argv[2]), sys.argv[3]
with open(path, "w", encoding="utf-8") as f:
    json.dump({
        "cluster_uuid": 987654321,
        "peers": [{"id": 1, "addr": f"127.0.0.1:{port}"}],
        "auth_token": tok,
    }, f)
PY

"$CAPPED" -m 4G -- "$CNODE" serve \
    --id 1 \
    --anchor "$ANCHOR" \
    --bind "127.0.0.1:$CNODE_PORT" \
    --data "$TMPDIR/cnode-1.redb" >"$CNODE_LOG" 2>&1 &
PIDS+=($!)

for i in 1 2 3; do
    sport="$((PORT_BASE + i))"
    "$CAPPED" -m 4G -- "$SNODE" \
        --mem \
        --bearer udp \
        --lanes 1 \
        --mtu 4096 \
        --bind-ip 127.0.0.1 \
        --port "$sport" \
        --cnode-anchor "$ANCHOR" \
        --node-id "$i" \
        --rack "rack-$i" >"$TMPDIR/snode-$i.log" 2>&1 &
    PIDS+=($!)
done

sleep 1.0

"$CAPPED" -m 4G -- "$LFSNODE" \
    --id 1 \
    --bind "127.0.0.1:$LFS_PORT" \
    --cnode-anchor "$ANCHOR" \
    --lanes 1 >"$LFS_LOG" 2>&1 &
PIDS+=($!)

lfs_ready=0
for _ in $(seq 1 200); do
    if grep -q '^ready lfsnode ' "$LFS_LOG" 2>/dev/null; then
        lfs_ready=1
        break
    fi
    sleep 0.05
done
if [[ "$lfs_ready" -ne 1 ]]; then
    echo "ERROR: timed out waiting for lfsnode ready line" >&2
    cat "$LFS_LOG" >&2 || true
    exit 1
fi

# Seed pool 1, LFS root, and ShardZero (group + shard 1 on node 1 lane 0).
MORZEDB_PROBE_ANCHOR="$ANCHOR" \
MORZEDB_PROBE_ADDR="127.0.0.1:$DB_PORT" \
MORZEDB_PROBE_TENANT="$TENANT" \
    timeout 60 "$CAPPED" -m 4G -- "$PROBE_BIN" live_syscall_seed --ignored --exact

"$CAPPED" -m 4G -- strace -f -ttt \
    -e trace=pread64,pwrite64,preadv,pwritev,preadv2,pwritev2,fsync,fdatasync,sync_file_range,openat,openat2,unlinkat,renameat,renameat2,getdents64,statx,fstat,poll,ppoll,epoll_wait,select,pselect6,recvfrom,sendto,nanosleep,clock_nanosleep,futex,prctl \
    -o "$TRACE" \
    "$DBNODE" \
    --node-id 1 \
    --tenant "$TENANT" \
    --bind "127.0.0.1:$DB_PORT" \
    --lanes 2 \
    --cnode-anchor "$ANCHOR" >"$DB_LOG" 2>&1 &
STRACE_PID=$!
PIDS+=($STRACE_PID)

db_ready=0
for _ in $(seq 1 200); do
    if ! kill -0 "$STRACE_PID" 2>/dev/null; then
        echo "ERROR: dbnode exited before becoming ready" >&2
        cat "$DB_LOG" >&2 || true
        exit 1
    fi
    if grep -q '^ready dbnode ' "$DB_LOG" 2>/dev/null; then
        db_ready=1
        break
    fi
    sleep 0.05
done
if [[ "$db_ready" -ne 1 ]]; then
    echo "ERROR: timed out waiting for dbnode ready line" >&2
    cat "$DB_LOG" >&2 || true
    exit 1
fi

t_ready="$(date +%s.%6N)"

# Drive live shinkansen OP_MORZEDB_RPC traffic directly via the pre-built binary.
PROBE_OUT="$TMPDIR/probe.out"
MORZEDB_PROBE_ADDR="127.0.0.1:$DB_PORT" \
MORZEDB_PROBE_TOKEN="$AUTH_TOKEN" \
MORZEDB_PROBE_TENANT="$TENANT" \
    timeout 60 "$CAPPED" -m 4G -- "$PROBE_BIN" live_syscall_probe --ignored --exact --nocapture >"$PROBE_OUT" 2>&1
cat "$PROBE_OUT"

t_done="$(date +%s.%6N)"

if ! grep -qE 'probe_rpcs=[1-9][0-9]*' "$PROBE_OUT"; then
    echo "ERROR: probe did not emit non-zero RPC count marker" >&2
    exit 1
fi

terminate_pids "$STRACE_PID"
wait "$STRACE_PID" 2>/dev/null || true

python3 - "$TRACE" "$t_ready" "$t_done" <<'PY'
import re
import sys

trace_path = sys.argv[1]
t_ready = float(sys.argv[2])
t_done = float(sys.argv[3])

try:
    with open(trace_path, "r", encoding="utf-8", errors="replace") as f:
        lines = f.readlines()
except OSError as exc:
    print(f"ERROR: failed to read strace output {trace_path}: {exc}", file=sys.stderr)
    sys.exit(1)

if not lines:
    print("ERROR: strace output is empty", file=sys.stderr)
    sys.exit(1)

error_markers = (
    "Operation not permitted",
    "PTRACE_SEIZE",
    "PTRACE_ATTACH",
    "Could not attach",
)
for line in lines:
    for marker in error_markers:
        if marker in line and "strace" in line:
            print(f"ERROR: strace error detected: {line.strip()}", file=sys.stderr)
            sys.exit(1)

# Reassemble per-TID `<unfinished ...>` / `<... <syscall> resumed>` lines so
# multi-threaded strace interleaving does not break single-line matchers.
unfinished_re = re.compile(r'^(\d+)\s+(\d+\.\d+)\s+(.*?)\s*<unfinished \.\.\.>\s*$')
resumed_re = re.compile(r'^(\d+)\s+(\d+\.\d+)\s+<\.\.\.\s+\S+\s+resumed>(.*)$')
pending = {}
assembled = []
for line in lines:
    um = unfinished_re.match(line)
    if um:
        tid, ts_str, prefix = um.group(1), um.group(2), um.group(3)
        if tid in pending:
            prev_ts, prev_prefix = pending.pop(tid)
            assembled.append(f"{tid} {prev_ts} {prev_prefix} <unfinished ...>\n")
        pending[tid] = (ts_str, prefix)
        continue
    rm = resumed_re.match(line)
    if rm:
        tid, rest = rm.group(1), rm.group(3)
        if tid in pending:
            orig_ts, prefix = pending.pop(tid)
            assembled.append(f"{tid} {orig_ts} {prefix}{rest}\n")
        else:
            assembled.append(line)
        continue
    assembled.append(line)
for tid, (orig_ts, prefix) in pending.items():
    assembled.append(f"{tid} {orig_ts} {prefix} <unfinished ...>\n")
lines = assembled

prctl_re = re.compile(r'^(\d+)\s+\d+\.\d+\s+prctl\(PR_SET_NAME,\s*"(dbnode-lane-[^"]*)"')
banned = (
    "pread64|pwrite64|preadv|pwritev|preadv2|pwritev2|"
    "fsync|fdatasync|sync_file_range|"
    "openat|openat2|unlinkat|renameat|renameat2|getdents64|statx|fstat|"
    "poll|ppoll|epoll_wait|select|pselect6|recvfrom|sendto|nanosleep|clock_nanosleep"
)
syscall_re = re.compile(rf'^(\d+)\s+(\d+\.\d+)\s+({banned})\b')
futex_re = re.compile(r'^(\d+)\s+(\d+\.\d+)\s+futex\(')

lane_tids = {}
for line in lines:
    m = prctl_re.match(line)
    if m:
        lane_tids[m.group(1)] = m.group(2)

if len(lane_tids) < 2:
    print(
        f"ERROR: expected at least 2 dbnode-lane-* threads, found {len(lane_tids)}: {lane_tids}",
        file=sys.stderr,
    )
    sys.exit(1)

# Known upstream turso_core@8383e6c bug (core/storage/journal_mode.rs:59):
# logical_log_exists() calls std::path::Path::exists(":memory:.db-log") even
# when backed by MemoryIO. Permit ONLY that exact ENOENT statx and report it
# explicitly so no other statx or data/fs syscall is ever hidden.
known_upstream_re = re.compile(
    r'^\d+\s+\d+\.\d+\s+statx\(AT_FDCWD,\s*":memory:\.db-log",\s*'
    r'AT_STATX_SYNC_AS_STAT,\s*STATX_ALL,\s*0x[0-9a-fA-F]+\)\s*=\s*-1 ENOENT\b'
)

violations = []
upstream_memory_statx = 0
futex_calls = 0
futex_samples = []
for line in lines:
    fm = futex_re.match(line)
    if fm:
        tid, ts_str = fm.group(1), fm.group(2)
        ts = float(ts_str)
        if tid in lane_tids and t_ready <= ts <= t_done:
            futex_calls += 1
            if len(futex_samples) < 10:
                futex_samples.append(f"{lane_tids[tid]} (tid={tid}) @ {ts_str}: {line.strip()}")
    m = syscall_re.match(line)
    if not m:
        continue
    tid, ts_str, sc = m.group(1), m.group(2), m.group(3)
    ts = float(ts_str)
    if tid in lane_tids and t_ready <= ts <= t_done:
        raw = line.strip()
        if known_upstream_re.match(raw):
            upstream_memory_statx += 1
            continue
        violations.append((lane_tids[tid], tid, ts_str, sc, raw))

if futex_calls:
    print(
        f"NOTE: observed {futex_calls} futex() call(s) on dbnode-lane-* threads "
        f"during steady-state window [{t_ready:.6f}, {t_done:.6f}]:"
    )
    for sample in futex_samples:
        print(f"  {sample}")

if violations:
    print(
        f"FAIL: {len(violations)} forbidden synchronous syscall(s) on dbnode-lane-* threads "
        f"in [{t_ready:.6f}, {t_done:.6f}]:",
        file=sys.stderr,
    )
    for name, tid, ts_str, sc, raw in violations[:20]:
        print(f"  {name} (tid={tid}) @ {ts_str}: {sc} :: {raw}", file=sys.stderr)
    sys.exit(1)

if upstream_memory_statx:
    print(
        f"NOTE: observed {upstream_memory_statx} known upstream turso_core@8383e6c "
        f"statx(\":memory:.db-log\") = -1 ENOENT call(s) (core/storage/journal_mode.rs:59)"
    )

print(
    f"PASS: 0 forbidden synchronous syscalls on {len(lane_tids)} dbnode-lane-* threads "
    f"during steady-state window [{t_ready:.6f}, {t_done:.6f}]"
)
PY
