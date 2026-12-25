#!/usr/bin/env bash
# Mechanical hot-path syscall gate: verify that attached lane reactor threads
# issue ZERO synchronous pread64/pwrite64/fsync/fdatasync syscalls during
# steady-state load.
# Usage:
#   ./scripts/check-hotpath-syscalls.sh            # snode (tmpfs backing image)
#   ./scripts/check-hotpath-syscalls.sh --lfsnode  # lfsnode (--lanes 2)
set -euo pipefail

MODE="snode"
while [ "$#" -gt 0 ]; do
  case "$1" in
    --lfsnode)
      MODE="lfsnode"
      shift
      ;;
    -h|--help)
      echo "Usage: $0 [--lfsnode]"
      exit 0
      ;;
    *)
      echo "ERROR: unknown argument: $1" >&2
      echo "Usage: $0 [--lfsnode]" >&2
      exit 2
      ;;
  esac
done

if ! command -v strace >/dev/null 2>&1; then
  echo "SKIP: strace not installed"
  exit 0
fi

# Verify that strace did not fail to attach due to ptrace restrictions or bad PIDs.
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

check_strace_alive() {
  local strace_pid="$1"
  local err_file="$2"
  local trace_file="$3"
  sleep 0.2
  check_strace_attach_err "$err_file" "$trace_file"
  if ! kill -0 "$strace_pid" 2>/dev/null; then
    echo "FAIL: strace exited before workload started (attach failed):" >&2
    cat "$err_file" >&2
    cat "$trace_file" >&2
    exit 1
  fi
}

run_snode_gate() {
  local img log trace strace_err spid strace_pid sync_count
  img="$(mktemp /dev/shm/morze-syscall-gate-XXXXXX.img)"
  log="$(mktemp /tmp/morze-syscall-snode-XXXXXX.log)"
  trace="$(mktemp /tmp/morze-syscall-strace-XXXXXX.log)"
  strace_err="$(mktemp /tmp/morze-syscall-strace-err-XXXXXX.log)"
  spid=""
  strace_pid=""
  cleanup() {
    if [ -n "$strace_pid" ]; then
      kill -INT "$strace_pid" 2>/dev/null || true
      wait "$strace_pid" 2>/dev/null || true
    fi
    if [ -n "$spid" ]; then
      kill -TERM "$spid" 2>/dev/null || true
      wait "$spid" 2>/dev/null || true
    fi
    rm -f "$img" "$log" "$trace" "$strace_err"
  }
  trap cleanup EXIT

  ./scripts/capped.sh -m 4G -- ./target/release/snode-fsck format-extent "$img" \
    --class nvme --shards 4 --unit-mib 4 --units 32 --meta-mib 16 >/dev/null

  ./scripts/capped.sh -m 4G -- ./target/release/snode \
    --device "$img" --device-flush durable --durable-commit-ms 2 \
    --bearer udp --lanes 2 --mtu 9000 --bind-ip 127.0.0.1 --port 19400 >"$log" 2>&1 &
  spid=$!

  for _ in $(seq 1 50); do
    grep -qE '"bind"' "$log" 2>/dev/null && break
    sleep 0.1
  done
  if ! kill -0 "$spid" 2>/dev/null; then
    echo "FAIL: snode exited before strace attach:" >&2
    cat "$log" >&2
    exit 1
  fi

  strace -f -e trace=pread64,pwrite64,fsync,fdatasync -o "$trace" -p "$spid" 2>"$strace_err" &
  strace_pid=$!
  check_strace_alive "$strace_pid" "$strace_err" "$trace"

  ./scripts/capped.sh -m 4G -- ./target/release/snode-bench \
    --server 127.0.0.1:19400 --bind-ip 127.0.0.1 --mtu 9000 --lanes 2 --shards 4 \
    --clients 4 --inflight 16 --size 4096 --chunks 2000 --chunk-timeout-ms 5000 >/dev/null

  kill -INT "$strace_pid" 2>/dev/null || true
  wait "$strace_pid" 2>/dev/null || true
  strace_pid=""

  check_strace_attach_err "$strace_err" "$trace"
  sync_count="$(grep -cE 'pread64|pwrite64|fsync|fdatasync' "$trace" || true)"
  if [ "$sync_count" -ne 0 ]; then
    echo "FAIL: detected $sync_count synchronous I/O syscalls on snode during load:" >&2
    head -n 20 "$trace" >&2
    exit 1
  fi
  echo "PASS: 0 synchronous pread64/pwrite64/fsync/fdatasync syscalls on snode during steady-state load"
}

run_lfsnode_gate() {
  local tmpdir anchor cnode_log lfs_log trace strace_err
  local cnode_pid="" lfs_pid="" strace_pid=""
  local snode_pids=()
  local lane_tids=()
  local p_args=()
  local comm_file tid sync_count

  tmpdir="$(mktemp -d /tmp/morze-syscall-lfsnode-XXXXXX)"
  anchor="$tmpdir/anchor.json"
  cnode_log="$tmpdir/cnode.log"
  lfs_log="$tmpdir/lfsnode.log"
  trace="$tmpdir/strace.log"
  strace_err="$tmpdir/strace.err"

  cleanup() {
    if [ -n "$strace_pid" ]; then
      kill -INT "$strace_pid" 2>/dev/null || true
      wait "$strace_pid" 2>/dev/null || true
    fi
    if [ -n "$lfs_pid" ]; then
      kill -TERM "$lfs_pid" 2>/dev/null || true
      wait "$lfs_pid" 2>/dev/null || true
    fi
    for pid in "${snode_pids[@]}"; do
      kill -TERM "$pid" 2>/dev/null || true
      wait "$pid" 2>/dev/null || true
    done
    if [ -n "$cnode_pid" ]; then
      kill -TERM "$cnode_pid" 2>/dev/null || true
      wait "$cnode_pid" 2>/dev/null || true
    fi
    rm -rf "$tmpdir"
  }
  trap cleanup EXIT

  cat >"$anchor" <<'EOF'
{
  "cluster_uuid": 1,
  "peers": [
    { "id": 1, "addr": "127.0.0.1:19410" }
  ],
  "auth_token": null
}
EOF

  ./scripts/capped.sh -m 4G -- ./target/release/cnode serve \
    --id 1 --anchor "$anchor" --data "$tmpdir/cnode-1.redb" \
    --bind 127.0.0.1:19410 >"$cnode_log" 2>&1 &
  cnode_pid=$!
  sleep 0.5
  if ! kill -0 "$cnode_pid" 2>/dev/null; then
    echo "FAIL: cnode exited before lfsnode started:" >&2
    cat "$cnode_log" >&2
    exit 1
  fi

  for i in 1 2 3; do
    ./scripts/capped.sh -m 4G -- ./target/release/snode \
      --bind-ip 127.0.0.1 --port "$((19410 + i))" --lanes 1 --mem \
      --cnode-anchor "$anchor" --node-id "$i" --rack "rack-$i" \
      >"$tmpdir/snode-$i.log" 2>&1 &
    snode_pids+=("$!")
  done
  sleep 0.5

  ./scripts/capped.sh -m 4G -- ./target/release/lfsnode \
    --id 1 --bind 127.0.0.1:19420 --cnode-anchor "$anchor" --lanes 2 \
    >"$lfs_log" 2>&1 &
  lfs_pid=$!

  for _ in $(seq 1 50); do
    grep -qE 'listening on' "$lfs_log" 2>/dev/null && break
    sleep 0.1
  done
  if ! kill -0 "$lfs_pid" 2>/dev/null; then
    echo "FAIL: lfsnode exited before strace attach:" >&2
    cat "$lfs_log" >&2
    exit 1
  fi

  for comm_file in "/proc/$lfs_pid/task"/*/comm; do
    [ -r "$comm_file" ] || continue
    if grep -qE '^lfsnode-lane-' "$comm_file" 2>/dev/null; then
      tid="$(basename "$(dirname "$comm_file")")"
      lane_tids+=("$tid")
      p_args+=("-p" "$tid")
    fi
  done

  if [ "${#lane_tids[@]}" -eq 0 ]; then
    echo "FAIL: no lfsnode-lane-* threads found under pid $lfs_pid" >&2
    exit 1
  fi

  strace -e trace=pread64,pwrite64,fsync,fdatasync -o "$trace" "${p_args[@]}" 2>"$strace_err" &
  strace_pid=$!
  check_strace_alive "$strace_pid" "$strace_err" "$trace"

  ./scripts/capped.sh -m 4G -- ./target/release/lfsnode-bench \
    --cnode-anchor "$anchor" --workload stat --clients 4 --ops 2000 \
    --lanes 2 --timeout-ms 5000 >/dev/null

  kill -INT "$strace_pid" 2>/dev/null || true
  wait "$strace_pid" 2>/dev/null || true
  strace_pid=""

  check_strace_attach_err "$strace_err" "$trace"
  sync_count="$(grep -cE 'pread64|pwrite64|fsync|fdatasync' "$trace" || true)"
  if [ "$sync_count" -ne 0 ]; then
    echo "FAIL: detected $sync_count synchronous I/O syscalls on lfsnode-lane-* threads during load:" >&2
    head -n 20 "$trace" >&2
    exit 1
  fi
  echo "PASS: 0 synchronous pread64/pwrite64/fsync/fdatasync syscalls on ${#lane_tids[@]} lfsnode-lane-* threads during steady-state load"
}

if [ "$MODE" = "lfsnode" ]; then
  run_lfsnode_gate
else
  run_snode_gate
fi
