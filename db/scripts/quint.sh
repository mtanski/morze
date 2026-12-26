#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/.."

QUINT="${QUINT:-../morze/models/shinkansen/node_modules/.bin/quint}"
QUINT_SAMPLES="${QUINT_SAMPLES:-2000}"
WITNESS_SAMPLES="${WITNESS_SAMPLES:-500}"
QUINT_STEPS="${QUINT_STEPS:-40}"

if ! command -v "$QUINT" >/dev/null 2>&1 && [[ ! -x "$QUINT" ]]; then
  echo "error: quint binary not found at $QUINT (set QUINT env var)" >&2
  exit 1
fi

check_witness() {
  local model="$1"
  local witness="$2"
  local label="$3"
  echo "=== witness: $model ($label: $witness) ==="
  local out
  if out=$("$QUINT" run --verbosity=0 \
      --max-samples="$WITNESS_SAMPLES" \
      --max-steps="$QUINT_STEPS" \
      --invariant="$witness" \
      "$model" 2>&1); then
    echo "error: witness '$label' ($witness) was NOT reached in $model" >&2
    echo "$out" >&2
    exit 1
  else
    if echo "$out" | grep -qE "Invariant violated|\[violation\]"; then
      echo "  reached: $label"
    else
      echo "error: unexpected quint failure while checking witness '$label' in $model:" >&2
      echo "$out" >&2
      exit 1
    fi
  fi
}

MODELS=(
  "models/split_and_failover.qnt"
  "models/outbox_gc_barrier.qnt"
  "models/shard_zero_election.qnt"
)

for model in "${MODELS[@]}"; do
  echo "=== parse: $model ==="
  "$QUINT" parse "$model"
  echo "=== typecheck: $model ==="
  "$QUINT" typecheck "$model"
  echo "=== run: $model (samples=$QUINT_SAMPLES steps=$QUINT_STEPS) ==="
  "$QUINT" run --verbosity=1 \
    --max-samples="$QUINT_SAMPLES" \
    --max-steps="$QUINT_STEPS" \
    --invariant=AllInvariants \
    "$model"
done

check_witness "models/split_and_failover.qnt" "WitnessNoSplitCommit" "commitSplit"
check_witness "models/split_and_failover.qnt" "WitnessNoSplitAbort" "abortSplit"
check_witness "models/split_and_failover.qnt" "WitnessNoSealAndFailover" "sealAndFailover"
check_witness "models/outbox_gc_barrier.qnt" "WitnessNoGcDelete" "gcDeletePack"
check_witness "models/shard_zero_election.qnt" "WitnessNoBootstrapContention" "bootstrapContention"

echo "All morzedb Quint models and reachability witnesses passed."
