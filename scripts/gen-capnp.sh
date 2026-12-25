#!/usr/bin/env bash
set -euo pipefail

# Build generated Cap'n Proto Rust code via Bazel and sync into src/gen/ for Cargo parity.
bazel build \
  //proto/lfsnode:lfs_disk_capnp_gen \
  //proto/lfsnode:lfs_rpc_capnp_gen \
  //proto/cnode:cnode_capnp_gen \
  //rnode:repair_capnp_gen \
  //blocks/log:log_manifest_capnp_gen

mkdir -p proto/lfsnode/src/gen proto/cnode/src/gen rnode/src/gen blocks/log/src/gen
cp -f bazel-bin/proto/lfsnode/lfs_disk_capnp.rs proto/lfsnode/src/gen/lfs_disk_capnp.rs
cp -f bazel-bin/proto/lfsnode/lfs_rpc_capnp.rs proto/lfsnode/src/gen/lfs_rpc_capnp.rs
cp -f bazel-bin/proto/cnode/cnode_capnp.rs proto/cnode/src/gen/cnode_capnp.rs
cp -f bazel-bin/rnode/repair_capnp.rs rnode/src/gen/repair_capnp.rs
cp -f bazel-bin/blocks/log/log_manifest_capnp.rs blocks/log/src/gen/log_manifest_capnp.rs
echo "Synced all 5 Cap'n Proto generated Rust modules"
