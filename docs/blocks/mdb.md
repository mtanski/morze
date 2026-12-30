# Sans-IO CoW B+Tree and Delta WAL (`morze-mdb`)

`blocks/mdb` is a pure-Rust, sans-IO per-shard metadata engine. It owns no
threads, sockets, or file handles; callers execute the returned byte-range
descriptors asynchronously over `io_uring` (`diskio::BlockDevice`).

## Description

`morze-mdb` stores per-shard chunk and extent metadata inside a fixed
contiguous region on disk, such as each shard in `diskio`'s `LaneExtentStore`.
It returns `GetResult::NeedPage`, `WalFlush`, and `CowFlush` descriptors so
that reactor lanes can batch writes and overlap I/O across fibers without
blocking `pread`, `pwrite`, or `fsync` system calls or internal mutexes.

Appending 4 KiB-aligned `MDBW` delta frames limits per-commit write
amplification, while periodic copy-on-write (CoW) checkpoints bound WAL replay
time. `PageCache` wraps `morze_cache::S3FifoCache` so that metadata scans do
not evict frequently accessed internal B+Tree nodes, while dirty pages remain
pinned until flushed.

### Shard Region Layout `[0 .. region_len)`

All offsets are aligned to 4 KiB (`PAGE_SIZE = 4096`):

| Range | Region | Magic |
| --- | --- | --- |
| `0 .. 4096` (`MANIFEST_A_OFFSET`) | Manifest A | `MZMD`, CRC32 |
| `4096 .. 8192` (`MANIFEST_B_OFFSET`) | Manifest B | `MZMD`, CRC32 |
| `wal_offset .. wal_offset + wal_len` | Delta WAL ring | `MDBW`, CRC32 |
| `pages_offset .. region_len` | CoW B+Tree pages | `MZPG`, CRC32 |

### Delta WAL Flush

1. `prepare_wal_flush_checked()` returns `WalFlushPrep::Ready(WalFlush)`, or
   returns `Empty` or `Full` when a CoW checkpoint is required.
2. After the caller durably writes the 4 KiB-aligned `MDBW` frame, it calls
   `commit_wal_flush(seq)`. On write failure, it calls `abort_wal_flush(seq)` so
   that pending operations are restored for retry.

### CoW Checkpoint Flush and Abort

1. `prepare_cow_flush()` allocates free pages without modifying any page
   referenced by the active manifest, snapshots dirty `mut_seq` values, and
   returns `CowFlush { page_writes, manifest_write, new_checkpoint_seq }`.
2. The caller must write and synchronize every entry in `page_writes` before
   writing `manifest_write` to the inactive A/B manifest slot.
3. Once both phases are durable, the caller invokes
   `complete_cow_flush(new_checkpoint_seq)` to flip `active_slot`, advance
   `manifest_gen` and `wal_checkpoint_seq`, mark unmodified written pages
   clean, and reclaim `superseded_pages`. Pages mutated after
   `prepare_cow_flush` remain dirty for the next checkpoint.
4. On an I/O failure before `manifest_write` lands, the caller invokes
   `abort_cow_flush()` to restore captured WAL operations and reclaim
   uncommitted allocations while leaving the active on-disk manifest untouched.

### Crash Recovery and Formal Model

`Mdb::recover` checks both `MZMD` slots (magic, `FORMAT_VERSION`, and CRC32),
selects the newest valid slot by `manifest_gen`, and replays valid `MDBW` frames
newer than `wal_checkpoint_seq`. `models/mdb.qnt` models `clientPut`,
`flushWal`, `prepareCowFlush`, `completeCowFlush`, `abortCowFlush`,
`crashMidCow`, and `recover` under `AllInvariants`.

## Examples

```rust
use morze_mdb::{GetResult, Mdb, ShardLayout, WalFlushPrep};

let layout = ShardLayout::from_region(1024 * 1024, 64 * 1024)?;
let mut db = Mdb::new(layout, 64);

db.put(b"chunk:1", b"extent-meta")?;
assert_eq!(db.get(b"chunk:1"), GetResult::Hit(Some(b"extent-meta".to_vec())));

// Step 1: flush delta WAL frame.
if let WalFlushPrep::Ready(wal) = db.prepare_wal_flush_checked() {
    // Caller writes `wal.data` at `wal.dev_off` and syncs it here.
    db.commit_wal_flush(wal.seq);
}

// Step 2: checkpoint dirty pages, then flip the inactive manifest slot.
if let Some(cow) = db.prepare_cow_flush()? {
    // Caller writes and syncs all `cow.page_writes`, then writes and syncs `cow.manifest_write`.
    db.complete_cow_flush(cow.new_checkpoint_seq);
}
# Ok::<(), std::io::Error>(())
```

## Notes

- **Fixed geometry:** `PAGE_SIZE = 4096`, `FORMAT_VERSION = 1`,
  `EMPTY_PAGE = u32::MAX`, `PAGE_HEADER_LEN = 24`, and `WAL_HEADER_LEN = 24`.
- **Key and entry limits:** `MAX_KEY_LEN = 512` bytes and
  `MAX_LEAF_ENTRY_BYTES = (PAGE_SIZE - PAGE_HEADER_LEN) / 2`.
- **Rollback on split errors:** `PageCache::restore_entry` restores the exact
  prior `CacheEntry` state (including `mut_seq` and the dirty flag) when a
  multi-page split fails (for example, `StorageFull`).
- **Page reuse exclusion:** The 64-bit word-parallel `BitSet` allocator skips
  `committed_pages`, `pending_pages`, `uncommitted_pages`, and cached pages
  until after a durable manifest flip.
- **WAL ring full:** When `prepare_wal_flush_checked()` returns
  `WalFlushPrep::Full`, callers must complete a CoW checkpoint before emitting
  additional WAL frames.

## See Also

[shared-blocks.md](shared-blocks.md), [cache.md](cache.md),
[diskio.md](diskio.md), [log.md](log.md)
