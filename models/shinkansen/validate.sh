#!/bin/bash
# Validate the shinkansen model and the crate it models.
#
# Steps, in order:
#   1. typecheck + simulate each Quint spec (specs are independent,
#      so they run in parallel; typecheck subsumes parse)
#   2. run the Rust suite (cargo test) to validate the implementation
#
# Why parallel: every `quint` call is a fresh node process and node
# startup alone is ~0.3s even on the native FS, so 9 sequential
# invocations cost ~6s of mostly-process-start overhead (measured
# 2026-12-09). The three specs share no state, so wall time is the
# slowest spec chain (~2.3s), not the sum.
#
# Speed note: Quint's node startup is ~13s PER INVOCATION when the
# model directory lives on a slow filesystem (a Windows-drive mount
# measured 2026-12-08: 12.7s startup across the 9p boundary vs 0.25s
# native -- node resolves ~59 module dirs at every start). This
# script mirrors the model to a tmpfs copy regardless, runs
# everything there, and mirrors results back: full validate in
# seconds instead of minutes on a slow mount. Edit the .qnt files
# in the repo; the mirror is rebuilt each run.
#
# Usage: bash validate.sh [--verify]   (--verify adds quint verify
#                                       for smalls.qnt, depth-limited)
set -euo pipefail

REPO="$(cd "$(dirname "$0")" && pwd)"
WORK="${QUINT_WORK:-/tmp/quint-shinkansen}"

# 0. Mirror model + harness to the native FS.
rm -rf "$WORK"
mkdir -p "$WORK" "$WORK/snode"
cp -r "$REPO"/*.qnt "$REPO/package.json" "$REPO/validate.sh" "$WORK/"
cp "$REPO"/../snode/*.qnt "$WORK/snode/"
if [ ! -d "$WORK/node_modules" ]; then
  ln -s "$REPO/node_modules" "$WORK/node_modules"
fi
cd "$WORK"
Q="node node_modules/@informalsystems/quint/dist/src/cli.js"

echo "=== 1. quint typecheck + run, per spec, in parallel ==="
pids=()
for spec in smalls.qnt blk.qnt peer.qnt hello.qnt lanering.qnt snode/extent_store.qnt; do
  (
    echo "--- $spec: typecheck"
    $Q typecheck "$spec"
    echo "--- $spec: run (all declared invariants)"
    if [ "$spec" = "snode/extent_store.qnt" ]; then
      $Q run --invariant=AllInvariants "$spec"
    else
      $Q run "$spec"
    fi
  ) &
  pids+=($!)
done
fail=0
for p in "${pids[@]}"; do
  wait "$p" || fail=1
done
if [ "$fail" -ne 0 ]; then
  echo "FAIL: a quint spec failed (see output above)" >&2
  exit 1
fi

if [ "${1:-}" = "--verify" ]; then
  echo
  echo "=== 2b. quint verify (smalls_shrunk.qnt, exhaustive) ==="
  $Q verify smalls_shrunk.qnt
  echo "=== 2c. quint verify (hello.qnt, exhaustive) ==="
  $Q verify hello.qnt
  echo "=== 2d. quint verify (lanering.qnt, exhaustive liveness) ==="
  $Q verify lanering.qnt --main laneringShrunk --temporal every_op_completes --backend tlc
  $Q verify lanering.qnt --main laneringShrunk --temporal no_wait_with_work --backend tlc
fi

echo
echo "=== 2. Rust suite ==="
cd "$REPO/../../shinkansen"
# The shared build dir, the justfile's default (`<repo>/target`, on
# disk); the suite runs under a memory cap (scripts/capped.sh).
CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$REPO/../../target}" \
    ../scripts/capped.sh -m 4G -- cargo test --quiet

echo
echo "OK: model invariants hold and the Rust test suite is green."
echo "(The model checks and the code tests pass; nothing here links"
echo "a model invariant to the code that should satisfy it.)"
