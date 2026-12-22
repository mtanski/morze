#!/usr/bin/env bash
# Unified Quint model gate for morze.
# Runs parse, typecheck, and randomized simulation across:
#   - models/cnode/cluster_map.qnt
#   - models/lfsnode/subtree_split_merge.qnt
#   - models/rnode/repair_queue.qnt
#   - models/snode/diskstore.qnt
#   - models/snode/extent_store.qnt
#   - models/snode/flush.qnt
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
run_model "models/snode/extent_store.qnt" "AllInvariants"

# diskstore.qnt and flush.qnt declare individual `invariant` predicates.
for inv in no_wrong_data newest_wins one_winner flushed_present live_accounting tails_honest watermark_sane seg_gen_fencing checkpoint_within_flushed reads_on_valid_disk gc_copy_safe; do
  run_model "models/snode/diskstore.qnt" "$inv"
done

for inv in F1_acked_durable F2_delayed_unsynced_honest F3_no_dangling_durable_meta F4_no_stuck_parked_acks F5_sync_covered_bounded; do
  run_model "models/snode/flush.qnt" "$inv"
done

if [[ "$QUICK" -eq 0 ]]; then
  echo "=== models/shinkansen/validate.sh ==="
  bash models/shinkansen/validate.sh
fi

echo "OK: all Quint checks passed."
