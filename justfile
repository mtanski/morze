# Project-level task runner for morze.
# CARGO_TARGET_DIR stays on disk at `<repo>/target` (never on tmpfs).

export CARGO_TARGET_DIR := env_var_or_default("CARGO_TARGET_DIR", justfile_directory() / "target")

[private]
help:
    @just --list

# --- Build and test ---

# Build all workspace crates in release mode.
build:
    cargo build --release --workspace

# Run the workspace Cargo test suite under a hard memory cap.
test:
    bash scripts/capped.sh -m 6G -- cargo test --release --workspace -j 2

# Run all default Bazel unit tests.
bazel-test:
    bash scripts/capped.sh -m 6G -- bazel test --jobs=4 //...

# Run the full Bazel integration/E2E/RDMA/language-binding suite.
e2e:
    bash scripts/capped.sh -m 6G -- bazel test --jobs=4 --config=e2e //:e2e

# Verify documentation citations, ASCII encoding, and LF endings.
docs:
    bash scripts/capped.sh -m 6G -- bazel test --jobs=4 --config=integration //shinkansen:docs

# Run repository hygiene checks (hot-path rules, ASCII, LF, file sizes, capnp).
hygiene:
    bash scripts/check-hygiene.sh

# Run the unified Quint model gate across all 22 specs + reachability checks + unfenced doorbell counterexample.
quint *ARGS:
    bash scripts/capped.sh -m 6G -- bash scripts/quint.sh {{ARGS}}

# Verify zero forbidden synchronous syscalls on snode lane threads.
syscalls-snode:
    bash scripts/capped.sh -m 6G -- bash scripts/check-hotpath-syscalls.sh

# Verify zero forbidden synchronous syscalls on lfsnode lane threads.
syscalls-lfs:
    bash scripts/capped.sh -m 6G -- bash scripts/check-hotpath-syscalls.sh --lfsnode

# Verify zero forbidden synchronous syscalls on dbnode lane threads.
syscalls-db:
    bash scripts/capped.sh -m 6G -- bash scripts/check-dbnode-syscalls.sh

# Run all three hot-path syscall gates sequentially.
syscalls: syscalls-snode syscalls-lfs syscalls-db

# Pre-push validation gate.
prepush: hygiene (quint "--quick") docs bazel-test e2e

# Run any command under a hard memory cap: just capped -m 6G -- cmd args...
capped *ARGS:
    bash scripts/capped.sh {{ARGS}}

# --- Integration and benchmarks ---

# Integration tests / benchmarks over the netns+veth pair.
integration *ARGS:
    bash scripts/integration.sh {{ARGS}}

# Single-lane saturation sweep across RAM and NVMe backends.
lane-ceiling *ARGS:
    bash scripts/lane-ceiling.sh {{ARGS}}

# Single-lane AF_XDP vs UDP comparison over veth at MTU 1500.
afxdp-bench:
    bash scripts/lane-ceiling.sh afxdp

# Local E2E suite: SoftRoCE (rdma_rxe+veth), CUDA GPU EC/ULRC recovery, and PyTorch.
e2e-rdma-gpu *ARGS:
    bash scripts/e2e-local-rdma-gpu.sh {{ARGS}}

# --- Language bindings (FFI / C++ / Go) ---

# Build the release C FFI static library and C++ binaries.
lang-build:
    cargo build --release --manifest-path client/lang/ffi/Cargo.toml
    make -C client/lang/cpp

# Run FFI unit tests and Go tests under a memory cap.
lang-test: lang-build
    bash scripts/capped.sh -m 4G -- cargo test --manifest-path client/lang/ffi/Cargo.toml
    cd client/lang/go && bash ../../../scripts/capped.sh -m 4G -- go test -v ./...

# --- Environment ---

# One-off bootstrap: build workspace and install the Quint CLI locally.
setup:
    cargo build --workspace
    cd models/shinkansen && npm ci --no-audit --no-fund

# Report expected toolchain versions.
doctor:
    #!/usr/bin/env bash
    set -euo pipefail
    for tool in cargo bazel node npm npx just strace python3; do
      if command -v "$tool" >/dev/null 2>&1; then
        printf "%-10s %s\n" "$tool" "$($tool --version 2>&1 | head -1)"
      else
        echo "$tool MISSING"
      fi
    done
    echo "---"
    models/shinkansen/node_modules/.bin/quint --version
    echo "OK"

# Remove Cargo build artifacts (keeps node_modules).
clean:
    rm -rf "{{CARGO_TARGET_DIR}}"

# Remove Cargo build artifacts and the local Quint CLI install.
clean-all:
    rm -rf "{{CARGO_TARGET_DIR}}" models/shinkansen/node_modules
