#!/usr/bin/env bash
# Mechanical hot-path syscall gate for `mdnode`.
#
# Verifies via `strace` (if installed, otherwise prints SKIP and exits 0) that
# `mdnode-lane-*` threads issue zero synchronous pread64/pwrite64/fsync/fdatasync
# syscalls during steady-state `morzedb-bench` load even with `--log-level debug`.
#
# Usage:
#   ./scripts/check-hotpath-syscalls.sh
set -euo pipefail

if ! command -v strace >/dev/null 2>&1; then
  echo "SKIP: strace not installed"
  exit 0
fi

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CAPPED="${MORZE_CAPPED:-$REPO_ROOT/../morze/scripts/capped.sh}"
MDNODE_BIN="${MDNODE_BIN:-$REPO_ROOT/target/release/mdnode}"
BENCH_BIN="${BENCH_BIN:-$REPO_ROOT/target/release/morzedb-bench}"

if [ ! -x "$CAPPED" ]; then
  echo "SKIP: capped.sh not executable at $CAPPED"
  exit 0
fi

if [ ! -x "$MDNODE_BIN" ]; then
  echo "SKIP: mdnode binary not built at $MDNODE_BIN"
  exit 0
fi
if [ ! -x "$BENCH_BIN" ]; then
  echo "SKIP: morzedb-bench binary not built at $BENCH_BIN"
  exit 0
fi

check_strace_attach_err() {
  local err_file="$1"
  local trace_file="$2"
  if grep -qE 'Operation not permitted|PTRACE_SEIZE|attach:|ptrace\(' "$err_file" 2>/dev/null ||
     grep -qE 'Operation not permitted|PTRACE_SEIZE|attach:|ptrace\(' "$trace_file" 2>/dev/null; then
    echo "FAIL: strace failed to attach:" >&2
    cat "$err_file" >&2
    cat "$trace_file" >&2
    exit 1
  fi
}

tmpdir="$(mktemp -d /tmp/morzedb-syscall-gate-XXXXXX)"
mdnode_log="$tmpdir/mdnode.log"
trace="$tmpdir/strace.log"
strace_err="$tmpdir/strace.err"
wrapper_pid=""
mdnode_pid=""
strace_pid=""

cleanup() {
  if [ -n "$strace_pid" ]; then
    kill -INT "$strace_pid" 2>/dev/null || true
    wait "$strace_pid" 2>/dev/null || true
  fi
  if [ -n "$mdnode_pid" ]; then
    kill -TERM "$mdnode_pid" 2>/dev/null || true
  fi
  if [ -n "$wrapper_pid" ]; then
    kill -TERM "$wrapper_pid" 2>/dev/null || true
    wait "$wrapper_pid" 2>/dev/null || true
  fi
  rm -rf "$tmpdir"
}
trap cleanup EXIT

find_descendant_comm() {
  local root_pid="$1"
  local target_comm="$2"
  local queue=("$root_pid")
  while [ "${#queue[@]}" -gt 0 ]; do
    local cur="${queue[0]}"
    queue=("${queue[@]:1}")
    if [ -r "/proc/$cur/comm" ] && [ "$(cat "/proc/$cur/comm" 2>/dev/null || true)" = "$target_comm" ]; then
      echo "$cur"
      return 0
    fi
    if command -v pgrep >/dev/null 2>&1; then
      while read -r child; do
        [ -n "$child" ] && queue+=("$child")
      done < <(pgrep -P "$cur" 2>/dev/null || true)
    fi
  done
  return 1
}

"$CAPPED" -m 4G -- "$MDNODE_BIN" \
  --id 1 \
  --bind 127.0.0.1:19450 \
  --data-dir "$tmpdir/data" \
  --lanes 2 \
  --log-level debug \
  --log-file "$tmpdir/debug.log" \
  >"$mdnode_log" 2>&1 &
wrapper_pid=$!

ready=0
for _ in $(seq 1 50); do
  if grep -qE 'listening on' "$mdnode_log" 2>/dev/null; then
    ready=1
    break
  fi
  if ! kill -0 "$wrapper_pid" 2>/dev/null; then
    break
  fi
  sleep 0.1
done
if [ "$ready" -ne 1 ]; then
  echo "FAIL: mdnode failed to start within 5s:" >&2
  cat "$mdnode_log" >&2
  exit 1
fi

mdnode_pid="$(find_descendant_comm "$wrapper_pid" "mdnode" || true)"
if [ -z "$mdnode_pid" ]; then
  echo "FAIL: could not locate mdnode child process under wrapper pid $wrapper_pid:" >&2
  cat "$mdnode_log" >&2
  exit 1
fi

lane_tids=()
p_args=()
for comm_file in "/proc/$mdnode_pid/task"/*/comm; do
  [ -r "$comm_file" ] || continue
  if grep -qE '^mdnode-lane-' "$comm_file" 2>/dev/null; then
    tid="$(basename "$(dirname "$comm_file")")"
    lane_tids+=("$tid")
    p_args+=("-p" "$tid")
  fi
done

if [ "${#lane_tids[@]}" -eq 0 ]; then
  echo "FAIL: no mdnode-lane-* threads found under pid $mdnode_pid" >&2
  exit 1
fi

strace -e trace=pread64,pwrite64,fsync,fdatasync -o "$trace" "${p_args[@]}" 2>"$strace_err" &
strace_pid=$!
sleep 0.2
check_strace_attach_err "$strace_err" "$trace"
if ! kill -0 "$strace_pid" 2>/dev/null; then
  echo "FAIL: strace exited before workload started:" >&2
  cat "$strace_err" >&2
  cat "$trace" >&2
  exit 1
fi

"$CAPPED" -m 4G -- "$BENCH_BIN" \
  --anchor 127.0.0.1:19450 \
  --ops 1000 \
  >/dev/null

kill -INT "$strace_pid" 2>/dev/null || true
wait "$strace_pid" 2>/dev/null || true
strace_pid=""

check_strace_attach_err "$strace_err" "$trace"
sync_count="$(grep -cE 'pread64|pwrite64|fsync|fdatasync' "$trace" || true)"
if [ "$sync_count" -ne 0 ]; then
  echo "FAIL: detected $sync_count synchronous I/O syscalls on mdnode-lane-* threads during load:" >&2
  head -n 20 "$trace" >&2
  exit 1
fi

echo "PASS: 0 synchronous pread64/pwrite64/fsync/fdatasync syscalls on ${#lane_tids[@]} mdnode-lane-* threads during steady-state load"
