# `morzedb-mdnode` Architecture & Editing Rules

This file captures the invariants specific to `crates/mdnode`. Follow them in
addition to the repository root rules.

## Durability Commit Order
Every persistent mutation must follow strict bottom-up durability ordering:
1. Validate invariants and fencing epochs first (reject stale owners, zero lease
   epochs, or out-of-range split keys before writing any chunk).
2. Write immutable child chunks (`MZST` SSTables, `LogManifest`, or WAL segments)
   to `ClusterMetaStore`.
3. Persist the new `LsmManifest` (and paired `morze-log` manifest for `Shard 0`).
4. CAS the root pointer (`MZR2`, 56 bytes, IEEE CRC32) or call
   `ShardZero::update_shard_manifest_fenced`.
5. Commit in-memory state only after the CAS succeeds.
6. Only AFTER durable root commit, enqueue obsolete chunks for GC via
   `PendingManifestGc::enqueue_after_snapshot(&proof)` (or decrement shared SST
   refcounts). On any write or CAS failure, clean up newly written chunks and
   leave in-memory state untouched.

`Shard 0` `save_snapshot` requires an active leader lease when
`require_leader_lease(true)` is enabled (always `true` in `MdnodeServer`). The
lease is checked both before writing chunks and immediately before the `MZR2`
CAS.

## Chunk-ID Layout (128-bit)
- **Shard 0 metadata chunks**: high tag bits `0xFFFF_0000_0000_0000_0000_0000_0000_0000`
  OR'd with a 48-bit mixed `(pid, salt, attempt)` and 64-bit `snapshot_gen`.
- **User-shard chunks**: lane-partitioned IDs with lane tag `0..=253`.
  `MdnodeConfig::validate` rejects `lanes > 253` because lane tags `254..=255`
  are reserved for background compaction/flush chunk IDs.
- **Persistent temp-pin tables**: deterministic per `(tenant_id, node_id)` via
  `server::temp_pins_chunk_id(tenant_id, node_id)`.

## Lock Ordering
Always acquire locks in this strict hierarchy:
1. `persist_mu` (`ShardZero::persist_mu`) BEFORE `inner` (`ShardZero::inner`).
   `save_snapshot_with_proof`, `reload_from_store`, `claim_orphaned_shards_durable`,
   and `ShardZeroLogManifestStore::put_durable` all acquire `persist_mu` first,
   snapshot under `inner.read()`, perform all `ClusterMetaStore` I/O with `inner`
   released, then re-acquire `inner.write()` to publish the committed pointer.
2. Never hold `inner` or a `TempPinTable` lock across network/storage I/O
   (`put_chunk`, `get_chunk`, `delete_chunk`, `cas_root_meta_pointer`).
   Use `PendingManifestGc::drain_ready_checked` to check pins outside delete I/O.

## `bg_store` vs `bg_raw_store`
- `bg_raw_store` is the uncached `ClusterMetaStore` used for durable writes,
  `MZR2` CAS commits, manifest loads, and GC deletes so background tasks never
  observe stale read-cache entries or pollute the hot Tier-2 NVMe read cache.
- `bg_store` (when wrapped with cache layers) is reserved for read paths where
  immutable SSTable/block caching is safe. Never route `cas_root_meta_pointer`
  or lease RPCs through a read-through cache; `delete_chunk` may route through
  `NvmeCachingClusterStore` specifically to invalidate cached entries before
  delegating to the underlying store.

## Hot-Path Discipline (Per-Lane Reactors)
- Lane threads (`mdnode-lane-*`) are shared-nothing: no `Mutex`, `RwLock`,
  `std::fs`, or `eprintln!` in inner lane execution loops.
- Do not issue synchronous `pread64`/`pwrite64`/`fsync`/`fdatasync` on lane
  threads; verify with `scripts/check-hotpath-syscalls.sh`.
- Use lock-free `rtrb` SPSC rings paired with wakeup doorbells for lane <->
  background handoff, and reuse scratch buffers across steps.
- Never use `serde_json` on `morze` protocol types (`ClusterMap`, `Anchor`,
  `LogManifest`); use their binary/native `encode`/`decode`/`load` helpers.
- All source and doc files must be 100% ASCII with LF line endings.
