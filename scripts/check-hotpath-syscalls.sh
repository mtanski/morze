#!/usr/bin/env bash
# Mechanical hot-path syscall gate: verify that attached snode lane reactor
# threads issue ZERO synchronous pread64/pwrite64/fsync/fdatasync syscalls
# during steady-state PUT+GET load on a tmpfs backing image.
# Usage: ./scripts/check-hotpath-syscalls.sh
set -euo pipefail

if ! command -v strace >/dev/null 2>&1; then
  echo "SKIP: strace not installed"
  exit 0
fi

IMG="$(mktemp /dev/shm/morze-syscall-gate-XXXXXX.img)"
LOG="$(mktemp /tmp/morze-syscall-snode-XXXXXX.log)"
TRACE="$(mktemp /tmp/morze-syscall-strace-XXXXXX.log)"
trap 'rm -f "$IMG" "$LOG" "$TRACE"' EXIT

./scripts/capped.sh -m 4G -- ./target/release/snode-fsck format-extent "$IMG" \
  --class nvme --shards 4 --unit-mib 4 --units 32 --meta-mib 16 >/dev/null

./scripts/capped.sh -m 4G -- ./target/release/snode \
  --device "$IMG" --device-flush durable --durable-commit-ms 2 \
  --bearer udp --lanes 2 --mtu 9000 --bind-ip 127.0.0.1 --port 19400 >"$LOG" 2>&1 &
SPID=$!
trap 'kill -TERM "$SPID" 2>/dev/null || true; wait "$SPID" 2>/dev/null || true; rm -f "$IMG" "$LOG" "$TRACE"' EXIT

for _ in $(seq 1 50); do
  grep -qE '"bind"' "$LOG" 2>/dev/null && break
  sleep 0.1
done

strace -f -e trace=pread64,pwrite64,fsync,fdatasync -o "$TRACE" -p "$SPID" &
STRACE_PID=$!
sleep 0.2

./scripts/capped.sh -m 4G -- ./target/release/snode-bench \
  --server 127.0.0.1:19400 --bind-ip 127.0.0.1 --mtu 9000 --lanes 2 --shards 4 \
  --clients 4 --inflight 16 --size 4096 --chunks 2000 --chunk-timeout-ms 5000 >/dev/null

kill -INT "$STRACE_PID" 2>/dev/null || true
wait "$STRACE_PID" 2>/dev/null || true

SYNC_COUNT="$(grep -cE 'pread64|pwrite64|fsync|fdatasync' "$TRACE" || true)"
if [ "$SYNC_COUNT" -ne 0 ]; then
  echo "FAIL: detected $SYNC_COUNT synchronous I/O syscalls on snode during load:"
  head -n 20 "$TRACE"
  exit 1
fi
echo "PASS: 0 synchronous pread64/pwrite64/fsync/fdatasync syscalls on snode during steady-state load"
