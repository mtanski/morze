#!/bin/bash
# sim.sh -- the long seeded sweep of the network simulator
# (shinkansen/tests/sim_net.rs): every shape x N seeds per shape,
# under the memory cap like every run of project code.
#
# usage: scripts/sim.sh [seeds]          (default 2000)
#
#   SIM_SEEDS=N  N seeds per shape, the same seeds across shapes
#                (1..=N); SIM_SEED=X inside the sweep runs only seed X.
#   SIM_SWEEP=1  (set here) recorded shapes -- the measured failures
#                of the current code -- run too: their violations are
#                the findings, printed with the per-shape summary, not
#                gate failures. A violation on a Pass shape is shrunk
#                to the minimal parameters that still fail and fails
#                the sweep with the pasteable regression.
#
# Prints the per-shape summary line per shape ([sim] name, seeds,
# violated, time) and, on a Pass-shape violation, the shrunk
# parameters and the full run report. Exit status: the test's.
set -u

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
# All crates share one target dir at the repo root (see the justfile).
export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$ROOT/target}"
export SIM_SEEDS="${1:-2000}"
export SIM_SWEEP=1

cd "$ROOT/shinkansen" || exit 1
exec "$ROOT/scripts/capped.sh" -m 4G -- cargo test --test sim_net -- --nocapture
