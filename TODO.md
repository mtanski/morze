# Roadmap / TODO

Open items for `morze` storage, networking, RDMA, and control plane.
For the built-in distributed SQL database (`db/` / `dbnode`), see [db/TODO.md](db/TODO.md).

## Runtime & Transport
- [ ] **Wire `LaneWaker` `PollAdd` into `snode::spawn_lane`:**
  - `diskio::UnitManagerHandle` already supports `set_lane_waker` and Dekker `wake()`; wire `DOMAIN_WAKE` `PollAdd` arming and sleep/wake barriers into `snode`'s lane reactor loop.
- [ ] **Expose optional `tls` feature in Bazel:**
  - `blocks/http` and `snode --features http-tls` work in Cargo; expose `rustls` / `rustls-pki-types` in `MODULE.bazel` so Bazel builds support `tls` as well.
- [ ] **Expose `clap` in Bazel** if migrating `client/cli-args` from its dependency-free parser to `clap::Parser`.
- [ ] **Investigate `shinkansen/tests/isolation.rs`:**
  - `small_replies_and_stream_messages_leave_from_different_sockets` and `a_session_client_needs_nothing` currently report `blk().sent_packets() == 0`.
- [ ] **Clear remaining `scripts/check-hygiene.sh` findings:**
  - Convert remaining non-ASCII lines in older files and audit legacy `Mutex` / `std::fs` uses in `shinkansen/src/bearer/{af_xdp_bearer,mod,mux}.rs` and `iouring_batch/bind.rs`.

## RDMA & GPUDirect RDMA
- [ ] **Live-verbs validation for striped EC/ULRC RDMA:**
  - Add SoftRoCE (`rdma_rxe`) / hardware-HCA integration coverage for direct `OP_POOL_GET_RANGE_RDMA` scatter-gather into `RemoteMrSlice` offsets (`MockRdmaBackend` tests pass today).
- [ ] **One-sided RDMA CQ integration in `AsyncSnodeClient`:**
  - Drive RDMA QPs directly from `AsyncSnodeClient::poll_into` for parity with `SnodeClient` (today `AsyncSnodeClient` uses UDP `Session`s with ULRC local-XOR recovery).
- [ ] **End-to-end GPU test for partial CPU-side span recovery:**
  - Wire `GpuSnodeClient::{get_into_gpu, get_range_into_gpu}` directly to `copy_recovered_spans_to_gpu` on GPU hardware (CPU-only span-recovery tests pass today).

## Ergonomics & Maintainability
- [ ] **Remove thin `AsyncSnodeClient::poll` forwarding alias** once remaining callers (`client/snode/tests/async_client.rs`, `lfsnode/src/server.rs`) use `poll_into`.
- [ ] **Standardize `SnodeClient` write return types** onto named `WriteOutcome` / `AppendOutcome` structs.
- [ ] **Split remaining large files by domain:** `cnode/src/node.rs`, `snode/src/main.rs`, `snode/src/lib.rs`, `diskio/src/device.rs`.
- [ ] **Deduplicate `now_ms()` / `unix_now_ms()` helpers** across crates.
- [ ] **Adopt `morze-cli-args` and `#![deny(unused_must_use)]` in remaining binaries/crates** (`diskio`, `snode`, `cnode`, `rnode`).
- [ ] **Add optional `CnodeLeaseTransport` adapter** bridging `morze-coord::HostLeaseManager` to `morze-cnode-client`.

## Higher-Level Services (Coming)
- [ ] **Object storage (S3-compatible) and snapshot packing** built on `snode` + `dbnode`.
- [ ] **NVMe-oF remote block volumes** with thin provisioning, snapshots, and lineage backed by `snode` + `dbnode`.

## Tier C: 1,000,000-Drive Heterogeneous Single-Cluster Scale
- [ ] **C1 -- Hierarchical `PlacementSet` (CopySets), per-set epoch fencing & partial client caching:**
  - Add `PlacementSet` (~1,000-4,000 drives) inside `ClusterMap` with 4-level capacity-weighted hierarchical HRW (`PlacementSet -> Rack -> Node -> Drive`) for `O(log N)` placement and `N_sets^2` CopySet durability.
  - Scope `snode` write fencing to `set_epoch` / `pg_epoch` with targeted redirect hints on `CODE_STALE_EPOCH`; allow immutable sealed reads regardless of reader epoch.
  - Add `OP_GET_MAP_SUMMARY` + lazy `OP_GET_PLACEMENT_SET` fetch with client LRU caching; hoist `RdmaCaps` from `DeviceRecord` to `NodeRecord`.
- [ ] **C2 -- Wide Cold LRC (e.g. `LRC(150, 10, 4)`) & online tiering:**
  - Add `ProtectionSpec::Lrc { k, local_groups, global_m, stripe_unit }` in `proto/cnode` and GF(2^8) LRC encoder + single-local-group fast decoder in `blocks/ec`.
  - Wire `client/snode` and `rnode` local-group recovery + background cold super-block re-encoding and heterogeneous media-tier write-cache placement (SLC/PLP-TLC ingest -> QLC / CMR / HM-SMR cold LRC).
- [ ] **C3 -- Per-host local manager (`mnode`), off-Raft liveness & spike recovery:**
  - Introduce per-host `mnode` aggregating local `snode` heartbeats/SMART/`usedBytes` uplink and fanning out `ClusterMap` deltas downlink.
  - Move heartbeats and `usedBytes` telemetry off Raft into soft-state health tracking with `Down -> down_out_grace_ms -> Out` separation.
  - Add priority-tiered `rnode` scheduling sharded by `PlacementSet` + per-lane `snode` repair QoS budgets; optionally partition `cnode` KV/leases across internal Raft groups; async `io_uring` `Mdb` page fault-in and `FsShardId > 24-bit` widening when needed.
