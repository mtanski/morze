#!/usr/bin/env bash
set -euo pipefail

# Build generated Cap'n Proto Rust code via Bazel and sync into src/gen/ for Cargo parity.
bazel build //proto/lfsnode:lfs_disk_capnp_gen
mkdir -p proto/lfsnode/src/gen
cp -f bazel-bin/proto/lfsnode/lfs_disk_capnp.rs proto/lfsnode/src/gen/lfs_disk_capnp.rs
echo "Synced proto/lfsnode/src/gen/lfs_disk_capnp.rs"
