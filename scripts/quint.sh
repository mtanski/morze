#!/usr/bin/env bash
# Unified Quint model gate for morze.
# Runs parse, typecheck, and randomized simulation across:
#   - models/cnode/cluster_map.qnt
#   - models/lfsnode/subtree_split_merge.qnt
#   - models/rnode/repair_queue.qnt
#   - models/rdma_rendezvous/rdma_rendezvous.qnt
#   - models/snode/extent_store.qnt
#   - models/shinkansen/validate.sh (unless --quick is passed)
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

QUINT="models/shinkansen/node_modules/.bin/quint"
if [[ ! -x "$QUINT" ]]; then
  echo "ERROR: Quint CLI not found at $QUINT" >&2
  echo "Run: just setup" >&2
  exit 1
fi

QUICK=0
SAMPLES="${QUINT_SAMPLES:-2000}"
STEPS="${QUINT_STEPS:-40}"

for arg in "$@"; do
  case "$arg" in
    --quick) QUICK=1 ;;
    -h|--help)
      echo "Usage: bash scripts/quint.sh [--quick]"
      exit 0
      ;;
    *)
      echo "ERROR: unknown argument: $arg" >&2
      exit 2
      ;;
  esac
done

run_model() {
  local file="$1"
  local inv="$2"
  echo "=== $file (invariant: $inv) ==="
  "$QUINT" parse "$file"
  "$QUINT" typecheck "$file"
  "$QUINT" run --verbosity=1 --max-samples="$SAMPLES" --max-steps="$STEPS" --invariant="$inv" "$file"
}

run_model "models/blocks/log.qnt" "AllInvariants"
run_model "models/blocks/ec_reencode.qnt" "AllInvariants"
run_model "models/cnode/cluster_map.qnt" "AllInvariants"
run_model "models/lfsnode/subtree_split_merge.qnt" "AllInvariants"
run_model "models/rnode/repair_queue.qnt" "AllInvariants"
run_model "models/rdma_rendezvous/rdma_rendezvous.qnt" "AllInvariants"
run_model "models/snode/extent_store.qnt" "AllInvariants"

if [[ "$QUICK" -eq 0 ]]; then
  echo "=== models/shinkansen/validate.sh ==="
  bash models/shinkansen/validate.sh
fi

echo "OK: all Quint checks passed."
