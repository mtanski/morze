#!/usr/bin/env bash
# Fail-closed hot-path syscall gate for standalone snode.
#
# Formats a 4-shard extent store on /dev/shm, runs a 2-lane snode as a
# direct child of strace (so yama.ptrace_scope = 1 permits tracing),
# drives steady-state PUT/GET traffic with snode-bench, and asserts that
# zero synchronous pread64/pwrite64/fsync/fdatasync syscalls occur on
# any snode-lane-* thread during the steady-state window.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
SNODE="$TARGET/release/snode"
BENCH="$TARGET/release/snode-bench"
FSCK="$TARGET/release/snode-fsck"
CAPPED="$ROOT/scripts/capped.sh"

for tool in strace python3; do
    if ! command -v "$tool" >/dev/null 2>&1; then
        echo "ERROR: required tool '$tool' not found in PATH" >&2
        exit 1
    fi
done

for bin in "$SNODE" "$BENCH" "$FSCK"; do
    if [[ ! -x "$bin" ]]; then
        echo "ERROR: missing executable $bin (build release binaries first)" >&2
        exit 1
    fi
done

PORT="${PORT:-19400}"
TMPDIR="$(mktemp -d /dev/shm/morze-syscall-gate.XXXXXX)"
IMG="$TMPDIR/store.img"
TRACE="$TMPDIR/snode.strace"
LOG="$TMPDIR/snode.log"
SNODE_PID=""

cleanup() {
    local rc=$?
    if [[ -n "$SNODE_PID" ]] && kill -0 "$SNODE_PID" 2>/dev/null; then
        kill -TERM "$SNODE_PID" 2>/dev/null || true
        wait "$SNODE_PID" 2>/dev/null || true
    fi
    rm -rf "$TMPDIR"
    return "$rc"
}
trap cleanup EXIT

"$CAPPED" -m 4G -- "$FSCK" format-extent "$IMG" \
    --class nvme --shards 4 --unit-mib 4 --units 32 --meta-mib 16

"$CAPPED" -m 4G -- strace -f -tt \
    -e trace=pread64,pwrite64,fsync,fdatasync,prctl \
    -o "$TRACE" \
    "$SNODE" \
    --device "$IMG" \
    --device-flush durable \
    --durable-commit-ms 2 \
    --bearer udp \
    --lanes 2 \
    --mtu 9000 \
    --bind-ip 127.0.0.1 \
    --port "$PORT" >"$LOG" 2>&1 &
SNODE_PID=$!

# Wait for the server ready line, failing closed if it exits early.
ready=0
for _ in $(seq 1 200); do
    if ! kill -0 "$SNODE_PID" 2>/dev/null; then
        echo "ERROR: snode exited before becoming ready" >&2
        cat "$LOG" >&2 || true
        exit 1
    fi
    if grep -q '^ready ' "$LOG" 2>/dev/null; then
        ready=1
        break
    fi
    sleep 0.05
done

if [[ "$ready" -ne 1 ]]; then
    echo "ERROR: timed out waiting for snode ready line" >&2
    cat "$LOG" >&2 || true
    exit 1
fi

t_ready="$(date +%H:%M:%S.%6N)"

"$CAPPED" -m 4G -- "$BENCH" \
    --server "127.0.0.1:$PORT" \
    --bind-ip 127.0.0.1 \
    --mtu 9000 \
    --lanes 2 \
    --shards 4 \
    --clients 4 \
    --inflight 16 \
    --size 4096 \
    --chunks 2000 \
    --chunk-timeout-ms 5000

t_bench_done="$(date +%H:%M:%S.%6N)"

kill -TERM "$SNODE_PID" 2>/dev/null || true
wait "$SNODE_PID" 2>/dev/null || true
SNODE_PID=""

python3 - "$TRACE" "$t_ready" "$t_bench_done" <<'PY'
import re
import sys

trace_path, t_ready, t_bench_done = sys.argv[1], sys.argv[2], sys.argv[3]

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

prctl_re = re.compile(r'^(\d+)\s+\d{2}:\d{2}:\d{2}\.\d+\s+prctl\(PR_SET_NAME,\s*"(snode-lane-[^"]*)"')
syscall_re = re.compile(r'^(\d+)\s+(\d{2}:\d{2}:\d{2}\.\d+)\s+(pread64|pwrite64|fsync|fdatasync)\b')

lane_tids = {}
for line in lines:
    m = prctl_re.match(line)
    if m:
        lane_tids[m.group(1)] = m.group(2)

if len(lane_tids) < 2:
    print(
        f"ERROR: expected at least 2 snode-lane-* threads, found {len(lane_tids)}: {lane_tids}",
        file=sys.stderr,
    )
    sys.exit(1)

violations = []
for line in lines:
    m = syscall_re.match(line)
    if not m:
        continue
    tid, ts, sc = m.group(1), m.group(2), m.group(3)
    if tid in lane_tids and t_ready <= ts <= t_bench_done:
        violations.append((lane_tids[tid], tid, ts, sc, line.strip()))

if violations:
    print(
        f"FAIL: {len(violations)} forbidden synchronous syscall(s) on snode-lane-* threads "
        f"in [{t_ready}, {t_bench_done}]:",
        file=sys.stderr,
    )
    for name, tid, ts, sc, raw in violations[:20]:
        print(f"  {name} (tid={tid}) @ {ts}: {sc} :: {raw}", file=sys.stderr)
    sys.exit(1)

print(
    f"PASS: 0 synchronous pread64/pwrite64/fsync/fdatasync syscalls on "
    f"{len(lane_tids)} snode-lane-* threads during steady-state window "
    f"[{t_ready}, {t_bench_done}]"
)
PY
