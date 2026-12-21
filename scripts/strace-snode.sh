#!/bin/bash
# strace-snode.sh -- SNODE_BIN override for a syscall census of one
# server run: the real snode runs under `strace -c -f`, the summary
# lands in $SNODE_STRACE_OUT when the server exits.
# usage (via the orchestrator):
#   SNODE_BIN=scripts/strace-snode.sh SNODE_STRACE_OUT=... \
#     scripts/integration.sh run read-cold ...
set -u
REAL="${SNODE_STRACE_REAL:-${CARGO_TARGET_DIR:-/home/mtanski/projects/morze/target}/release/snode}"
OUT="${SNODE_STRACE_OUT:?set SNODE_STRACE_OUT}"
exec strace -c -f -o "$OUT" "$REAL" "$@"
