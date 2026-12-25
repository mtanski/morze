# Project-level task runner for the shinkansen engine.
# One file, no plugins; anything you need to build or validate is one line here.

# Recipes assume a shell called bash; recipes need a real shell, so paths are plain style.
# CARGO_TARGET_DIR is set in every recipe: all crates share one target
# dir, `<repo>/target`, on DISK. It used to be a tmpfs under /tmp for
# speed, on a box where /tmp was not RAM; on a machine whose /tmp is a
# RAM-backed tmpfs that default held 8-11 GiB of a 30 GiB box, and a
# leaking test then OOM-killed the session. Override freely.

export CARGO_TARGET_DIR := env_var_or_default("CARGO_TARGET_DIR", justfile_directory() / "target")

default := "help"

[private]
help:
    @just --list

# --- Build / test ---

# Build the crate.
build:
    cd shinkansen && cargo build

# Run the Rust suite (unit + integration tests) under a hard memory cap
# (scripts/capped.sh: its own cgroup, 4 GiB, no swap, oom.group -- a
# runaway test dies alone).
test:
    cd shinkansen && bash ../scripts/capped.sh -m 4G -- cargo test

# The long seeded sweep of the network simulator: every shape,
# N seeds per shape (default 2000, scripts/sim.sh), under the same
# memory cap as `test`. Recorded shapes -- the measured failures of
# the current code -- run and print their findings; a violation on a
# Pass shape is shrunk and fails. Takes minutes; needs a quiet
# machine for the big counts.
sim *ARGS:
    bash scripts/sim.sh {{ARGS}}

# Any command under a memory cap: just capped -m 6G -- cmd args...
# (every run of project code goes through this; see AGENTS.md).
capped *ARGS:
    bash scripts/capped.sh {{ARGS}}

# Run the two-peer demo (client -> server -> client over localhost UDP).
demo:
    cd shinkansen && bash ../scripts/capped.sh -m 4G -- cargo run --example pingpong

# Run the serving example (crude server + client, plain poll loop).
serve:
    cd shinkansen && bash ../scripts/capped.sh -m 4G -- cargo run --example serving

# Run the RPC round-trip benchmark (full upper-layer path).
bench:
    cd shinkansen && bash ../scripts/capped.sh -m 4G -- cargo run --release --example bench_rpc

# Run the DPDK single-port echo smoke test (needs real DPDK bindings;
# bindgen feature enabled on dpdk-stdlib-sys).
dpdk:
    cd shinkansen && bash ../scripts/capped.sh -m 4G -- cargo run --features dpdk --example dpdk_pingpong

# Run the RPC round-trip benchmark (full upper-layer path).
bench-rpc:
    cd shinkansen && bash ../scripts/capped.sh -m 4G -- cargo run --release --example bench_rpc

# Run the in-memory metadata throughput/latency benchmark for lfsnode ShardEngine.
meta-bench:
    bash scripts/capped.sh -m 4G -- cargo run --release --manifest-path lfsnode/Cargo.toml --example meta_bench

# Run Quint models across cnode, lfsnode, snode (and shinkansen unless --quick).
quint *ARGS:
    bash scripts/quint.sh {{ARGS}}

# Verify the models (delegates to quint gate).
model *ARGS:
    just quint {{ARGS}}

# Full validation: the Quint model (all invariants) and the Rust suite.
validate:
    bash models/shinkansen/validate.sh

# Pre-push validation: all unit tests + full E2E/RDMA/client matrix via Bazel.
prepush:
    bash scripts/capped.sh -m 6G -- bazel test //...
    bash scripts/capped.sh -m 6G -- bazel test --config=e2e //:e2e

# Remove build artifacts: the shared target dir (keeps the model and node_modules).
clean:
    rm -rf "{{CARGO_TARGET_DIR}}"

# Remove build artifacts and the model's local CLI install.
clean-all:
    rm -rf "{{CARGO_TARGET_DIR}}" models/shinkansen/node_modules

# One-off bootstrap: build the crate and install the Quint CLI locally.
setup:
    cd shinkansen && cargo build
    cd models/shinkansen && npm install --no-save --silent @informalsystems/quint

# Report the toolchain versions the project expects, and fail if something
# is missing. This is the check to run first on a fresh machine.
doctor:
    #!/usr/bin/env bash
    set -e
    for tool in cargo node npm npx just; do
      if command -v "$tool" >/dev/null 2>&1; then
        printf "%-10s %s\n" "$tool" "$($tool --version 2>&1 | head -1)"
    else
        echo "$tool MISSING (see the recipe docs)"
    fi
    done
    echo "---"
    cd models/shinkansen && npx --no-install quint --version && cd ../..
    echo "OK"

# --- Integration harness (veth pair) ---

# Integration tests / benchmarks over the netns+veth pair, driven by
# scripts/integration.sh: real snode server lanes, snode-bench inside
# netns morze-test, one JSON baseline line per run under
# docs/perf/baselines/. Examples:
#   just integration list
#   just integration run small-4k backend=mem chunks=2000
#   just integration all --repeat 3
# Needs passwordless `sudo -n` (netns, veth, tc); uses the shared
# CARGO_TARGET_DIR exported above (integration.sh honors it).
integration *ARGS:
    bash scripts/integration.sh {{ARGS}}

# Bring the veth topology up by hand (idempotent). It outlives runs:
# start servers and drive snode-bench yourself.
integration-up:
    bash scripts/integration.sh up

# Tear the topology down (netem off, servers stopped, ns+veth gone).
integration-down:
    bash scripts/integration.sh down

# Single-lane (1 core) saturation sweep across mem-4k, nvme-4k,
# nvme-64k, and mem-1m (zero SSD writes).
lane-ceiling *ARGS:
    bash scripts/lane-ceiling.sh {{ARGS}}

# Single-lane AF_XDP vs UDP comparison over veth at MTU 1500
# (toggles morze1 tx-udp-segmentation off during the run and restores).
afxdp-bench:
    bash scripts/lane-ceiling.sh afxdp

# Multi-node Docker cluster and chaos E2E harness (3 cnode, 7 snode,
# 2 lfsnode, 1 rnode; leader kill, 2-snode disconnect, lfsnode zombie).
docker-e2e:
    bash scripts/docker-e2e.sh

# --- Language bindings (FFI / C++ / Go) ---

# Build the release C FFI static library and C++ test/bench binaries.
lang-build:
    cargo build --release --manifest-path client/lang/ffi/Cargo.toml
    make -C client/lang/cpp

# Run FFI unit tests and Go tests under a memory cap (scripts/capped.sh).
lang-test: lang-build
    bash scripts/capped.sh -m 4G -- cargo test --manifest-path client/lang/ffi/Cargo.toml
    cd client/lang/go && bash ../../../scripts/capped.sh -m 4G -- go test -v ./...
