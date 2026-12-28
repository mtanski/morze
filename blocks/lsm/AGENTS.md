# blocks/lsm Agent Notes

Sans-IO LSM-tree engine (`sstable.rs`, `manifest.rs`, `cache.rs`, `cursor.rs`, `bloom.rs`, `codec.rs`).

## Core Invariants
- **100% sans-IO:** No filesystem, network, clock, or thread I/O inside `blocks/lsm/src/`. Return `NeedBlock` / `LsmGet::NeedBlock` / `LsmScan::NeedBlock` when a block is absent from cache.
- **Manifest swaps:** Use `replace_manifest_preserve_memtables` when applying a new `LsmManifest` so live memtables and uncommitted overlays are not dropped. Never replace a live `LsmEngine` in place while memtables, overlays, or uncommitted drops exist.
- **Deferred CF drops (`pending_cf_drops`):** Track dropped column families in `pending_cf_drops: BTreeSet<u32>` until durable manifest commit clears them.
- **Incremental accounting:** Keep `memtable_bytes(cf_id)` / `active_memtable_bytes(cf_id)` updated incrementally on insert/overwrite/flush instead of rescanning the memtable.
- **Cycle detection:** `cursor.rs` tracks repeated `NeedBlock` requests per logical step and fails with a cycle error instead of looping forever when the caller fails to make forward progress.
- **Compression:** `zstd` is an unconditional dependency in both `Cargo.toml` and `BUILD.bazel` (`@crates//:zstd`).

## Testing
- Run tests under `scripts/capped.sh`:
  `timeout 180 ./scripts/capped.sh -m 4G -- cargo test -p morze-lsm --offline`
