# Roadmap / TODO

Deferred post-reorg items for `morze` storage, reliability, scale-out control
plane, filesystem tiering, and transport.

## Storage & Reliability (`snode` / `rnode`)
- [ ] **Local `snode` background CRC32 scrubber & bad-chunk log:**
  - Paced async `io_uring` reads (zero network traffic, non-blocking off-lane
    or rate-limited background pass) verifying chunk CRC32 checksums on disk.
  - Quarantine failing chunks so foreground reads return `CODE_CORRUPT`
    immediately and clients fail over to another replica or parity shard.
  - Append `(device_id, pool_id, chunk_id, encoding_id, detected_at_ms)` to a
    bounded, durable bad-chunk log exposed via `corrupt_seq` in `cnode`
    heartbeats, an `OP_LIST_CORRUPT` pull RPC for `rnode`, and metrics/status
    endpoints.
  - Clear the `corrupt` flag and log entry once `rnode` writes back a verified
    copy; escalate drives crossing an error threshold to `DeviceState::Degraded`
    -> `Out` so `rnode` writes repaired chunks to a healthy replacement drive.
- [ ] **Metadata-only cross-replica PG scrub:**
  - Exchange `(chunk_id, ver_epoch, ver_seq, crc)` digests across a PG's drives
    to detect silent replica divergence without transferring bulk payloads.
- [ ] **Online PG rebalance via `acting_overrides`:**
  - Rate-limited backfill from current acting set to ideal HRW targets with
    dual-write or WAL-seal fencing before atomic `acting_overrides` cutover and
    old-replica trim.
- [ ] **Repair QoS pacing & flap damping:**
  - Token-bucket bandwidth/IOPS budgets separating background repair/rebalance
    traffic from foreground I/O on `snode` and `rnode`.
  - `Down -> down_out_grace_ms -> Out` grace window in `cnode` so transient host
    reboots do not trigger unnecessary terabyte rebuilds.

## Control Plane & 200k-1M Drive Scale (`cnode`)
- [ ] **Lightweight `PoolPgMap` RPC for `snode`:**
  - Serve a compact `map_epoch` + `pool_id -> pg_count` summary (~4 KB) instead
    of full `ClusterMap` snapshots (~26 MB at 200k drives) to `snode`s.
- [ ] **Incremental `ClusterMap` epoch deltas:**
  - Ship ~200 B state-change deltas per drive flap to `lfsnode` and `rnode`
    instead of full snapshots (full snapshot only on cold join).
- [ ] **Off-Raft liveness, `mnode`, and cell sharding:**
  - Move heartbeats and `used_bytes` telemetry off Raft into soft-state health
    tracking, add a per-host local manager (`mnode`) to aggregate local `snode`
    uplinks, and shard clusters above ~200k drives into cells.
- [ ] **Secondary `(pool_id, pg_id, encoding_id)` RAM index in `ExtentFs`:**
  - Index chunks per PG in RAM so `OP_POOL_LIST_PG` on a single degraded PG
    never scans unrelated PGs on the same drive.

## Filesystem Tiering & Compaction (`lfsnode`)
- [ ] **Cross-chunk `EcStripeGroup` metadata, tail-packing & compaction:**
  - Store `EcStripeGroup` descriptors in sharded `lfsnode` metadata, tail-pack
    cold small files into wide stripes, and run a background compactor to
    reclaim space from partially deleted stripes.
- [ ] **`lfsnode`-resolved extent targets:**
  - Return `(chunk_id, targets[0..N], map_epoch)` directly from `lfsnode` on
    extent allocation/lookup so `client/fs` and `dbnode` perform direct
    client-to-`snode` I/O without pulling full `ClusterMap`s.

## Transport & Hardware
- [ ] **Real DPDK bearer in `shinkansen`:**
  - Implement a dedicated DPDK poll-mode bearer once a DPDK NIC testbed is
    available.
- [ ] **Live HCA / SoftRoCE (`rdma_rxe`) & GPUDirect validation:**
  - End-to-end validation for striped EC/ULRC RDMA scatter-gather reads and
    GPU-side partial span recovery on real hardware / SoftRoCE.
