#!/usr/bin/env bash
# Unified Quint model gate for morze.
# Runs parse, typecheck, and randomized simulation across all 22 specs
# (17 AllInvariants specs + 5 native-invariant shinkansen specs),
# reachability observations across key models, an unfenced Dekker counterexample
# check proving NoLostWakeup is non-vacuous, plus parse and typecheck on the
# shrunk verification variant smalls_shrunk.qnt.
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "$(readlink -f "${BASH_SOURCE[0]}")")/.." && pwd)"
cd "$REPO_ROOT"

QUINT="models/shinkansen/node_modules/.bin/quint"
if [[ ! -x "$QUINT" ]]; then
  echo "ERROR: Quint CLI not found at $QUINT" >&2
  echo "Run: (cd models/shinkansen && npm ci --no-audit --no-fund)" >&2
  exit 1
fi

QUICK=0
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

if [[ "$QUICK" -eq 1 ]]; then
  SAMPLES="${QUINT_SAMPLES:-200}"
  STEPS="${QUINT_STEPS:-25}"
else
  SAMPLES="${QUINT_SAMPLES:-2000}"
  STEPS="${QUINT_STEPS:-40}"
fi

run_all_inv_model() {
  local file="$1"
  echo "=== $file (invariant: AllInvariants, samples=$SAMPLES, steps=$STEPS) ==="
  "$QUINT" parse "$file"
  "$QUINT" typecheck "$file"
  "$QUINT" run --verbosity=1 --max-samples="$SAMPLES" --max-steps="$STEPS" --invariant=AllInvariants "$file"
}

run_native_inv_model() {
  local file="$1"
  echo "=== $file (native invariants, samples=$SAMPLES, steps=$STEPS) ==="
  "$QUINT" parse "$file"
  "$QUINT" typecheck "$file"
  "$QUINT" run --verbosity=1 --max-samples="$SAMPLES" --max-steps="$STEPS" "$file"
}

check_observation() {
  local file="$1"
  local obs="$2"
  echo "=== $file (observation: $obs, samples=$SAMPLES, steps=$STEPS) ==="
  "$QUINT" run --verbosity=1 --max-samples="$SAMPLES" --max-steps="$STEPS" --observation="$obs" "$file"
}

expect_invariant_failure() {
  local file="$1"
  local main_mod="$2"
  local inv="$3"
  local w_samples="$SAMPLES"
  local w_steps="$STEPS"
  if [[ "$w_samples" -lt 2000 ]]; then w_samples=2000; fi
  if [[ "$w_steps" -lt 40 ]]; then w_steps=40; fi
  echo "=== $file (expect failure: $main_mod::$inv) ==="
  if "$QUINT" run --verbosity=1 --main="$main_mod" --max-samples="$w_samples" --max-steps="$w_steps" --invariant="$inv" "$file"; then
    echo "ERROR: expected $main_mod::$inv to be violated, but it passed!" >&2
    exit 1
  fi
  echo "OK: $main_mod::$inv failed as expected (non-vacuous)."
}

for spec in \
  models/mdb.qnt \
  models/lsm.qnt \
  models/reactor/wakeup_doorbell.qnt \
  models/snode/extent_store.qnt \
  models/snode/replicated_extent.qnt \
  models/cnode/cluster_map.qnt \
  models/blocks/log.qnt \
  models/blocks/ec_reencode.qnt \
  models/lfsnode/subtree_split_merge.qnt \
  models/lfsnode/reflink_pending_gc.qnt \
  models/lfs_multilane/lfs_multilane.qnt \
  models/rnode/repair_queue.qnt \
  models/rdma_rendezvous/rdma_rendezvous.qnt \
  db/models/lsm_clear_flush_schema.qnt \
  db/models/outbox_gc_barrier.qnt \
  db/models/shard_zero_election.qnt \
  db/models/split_and_failover.qnt
do
  run_all_inv_model "$spec"
done

for spec in \
  models/shinkansen/smalls.qnt \
  models/shinkansen/blk.qnt \
  models/shinkansen/peer.qnt \
  models/shinkansen/hello.qnt \
  models/shinkansen/lanering.qnt
do
  run_native_inv_model "$spec"
done

check_observation models/reactor/wakeup_doorbell.qnt ObsProducerWokeParkedConsumer
check_observation models/reactor/wakeup_doorbell.qnt ObsConsumerCaughtPushBeforePark
check_observation models/snode/extent_store.qnt ObsStaleInFlightAppendFenced
check_observation models/snode/extent_store.qnt ObsRestartResharded
check_observation models/snode/replicated_extent.qnt ObsMixedSealedAndOffsetMismatch
check_observation models/snode/replicated_extent.qnt ObsVersionRepairCompleted
check_observation models/cnode/cluster_map.qnt ObsZombieCasFenced
check_observation models/cnode/cluster_map.qnt ObsProposeDedupedAcrossFailover
check_observation models/lfsnode/subtree_split_merge.qnt ObsSplitMergeCycle
check_observation models/lfsnode/subtree_split_merge.qnt ObsStaleAbortFenced
check_observation models/lfsnode/reflink_pending_gc.qnt ObsReflinkSharedSurvivedUnlink
check_observation models/lfsnode/reflink_pending_gc.qnt ObsFailClosedGcRetry
check_observation models/lfsnode/reflink_pending_gc.qnt ObsCrashDrainedPendingGc
check_observation models/rdma_rendezvous/rdma_rendezvous.qnt ObsStaleReadFenced
check_observation models/rdma_rendezvous/rdma_rendezvous.qnt ObsQpFaultRecovered
check_observation db/models/lsm_clear_flush_schema.qnt ObsDropCfWithConcurrentFlush
check_observation db/models/lsm_clear_flush_schema.qnt ObsReinsertAfterDropCf
check_observation db/models/lsm_clear_flush_schema.qnt ObsReopenWithSwappedRootpages
check_observation db/models/lsm_clear_flush_schema.qnt ObsConcurrentReclearPreserved
check_observation db/models/shard_zero_election.qnt ObsBootstrapContention
check_observation db/models/shard_zero_election.qnt ObsStaleLeaderFenced

expect_invariant_failure models/reactor/wakeup_doorbell.qnt wakeupDoorbellUnfenced NoLostWakeup
expect_invariant_failure db/models/outbox_gc_barrier.qnt outbox_gc_barrier WitnessNoGcDelete
expect_invariant_failure db/models/split_and_failover.qnt split_and_failover WitnessNoSplitCommit
expect_invariant_failure db/models/split_and_failover.qnt split_and_failover WitnessNoSplitAbort
expect_invariant_failure db/models/split_and_failover.qnt split_and_failover WitnessNoSealAndFailover

echo "=== models/shinkansen/smalls_shrunk.qnt (parse + typecheck + run) ==="
"$QUINT" parse models/shinkansen/smalls_shrunk.qnt
"$QUINT" typecheck models/shinkansen/smalls_shrunk.qnt
"$QUINT" run --verbosity=1 --max-samples="$SAMPLES" --max-steps="$STEPS" models/shinkansen/smalls_shrunk.qnt

echo "OK: all 22 Quint specs (+ smalls_shrunk.qnt), 21 observations, 4 db witnesses, and unfenced counterexample passed."
