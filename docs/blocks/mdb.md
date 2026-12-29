# Sans-IO CoW B+Tree and Delta WAL (`morze-mdb`)

`blocks/mdb` is a pure-Rust, sans-IO per-shard metadata engine. It owns no
threads, sockets, or file handles; callers execute the returned byte-range
descriptors asynchronously over `io_uring` (`diskio::BlockDevice`).

## 1. When to use

- Storing per-shard chunk/extent metadata inside a fixed contiguous region on
  disk (such as each shard in `diskio`'s `LaneExtentStore`).
- Embedding a crash-safe B+Tree on a reactor lane without `redb`, RocksDB, or
  blocking `pread`/`pwrite`/`fsync` syscalls.

## 2. Why This (and Not X)

- **Sans-IO CoW B+Tree + delta WAL vs `redb` / RocksDB on hot paths:** General
  embedded databases hide blocking disk I/O and locks behind synchronous APIs,
  breaking Morze's shared-nothing `io_uring` lane model. Returning
  `GetResult::NeedPage`, `WalFlush`, and `CowFlush` lets lanes batch writes and
  overlap I/O across fibers with zero hidden syscalls.
- **Delta WAL + periodic CoW checkpoint vs full-tree CoW per write:** Writing
  4 KiB-aligned `MDBW` delta frames keeps per-commit write amplification small,
  while periodic CoW checkpoints bound recovery replay time.
- **S3-FIFO `PageCache` vs LRU:** Uses `morze_cache::S3FifoCache` so metadata
  scans do not evict hot internal B+Tree nodes, while dirty pages stay pinned.

## 3. Two-phase WAL and CoW durability ordering

### Shard region layout `[0 .. region_len)`

All offsets are 4 KiB-aligned (`PAGE_SIZE = 4096`):

| Range | Region | Magic |
| --- | --- | --- |
| `0 .. 4096` (`MANIFEST_A_OFFSET`) | Manifest A | `MZMD`, CRC32 |
| `4096 .. 8192` (`MANIFEST_B_OFFSET`) | Manifest B | `MZMD`, CRC32 |
| `wal_offset .. wal_offset + wal_len` | Delta WAL ring | `MDBW`, CRC32 |
| `pages_offset .. region_len` | CoW B+Tree pages | `MZPG`, CRC32 |

### Delta WAL flush

1. `prepare_wal_flush_checked()` returns `WalFlushPrep::Ready(WalFlush)` (or
   `Empty` / `Full` when a CoW checkpoint is required).
2. After the caller durably writes the 4 KiB-aligned `MDBW` frame, call
   `commit_wal_flush(seq)`. On write failure, call `abort_wal_flush(seq)` so
   pending ops are restored for retry.

### CoW checkpoint flush and abort

1. `prepare_cow_flush()` allocates fresh free pages without touching any page
   referenced by the active manifest, snapshots dirty `mut_seq` values, and
   returns `CowFlush { page_writes, manifest_write, new_checkpoint_seq }`.
2. **Strict ordering:** write and sync **every** entry in `page_writes` before
   writing `manifest_write` to the inactive A/B manifest slot.
3. Once both phases are durable, call `complete_cow_flush(new_checkpoint_seq)`
   to flip `active_slot`, advance `manifest_gen` and `wal_checkpoint_seq`, mark
   unmodified written pages clean, and reclaim `superseded_pages`. Pages
   mutated after `prepare_cow_flush` remain dirty for the next checkpoint.
4. On I/O failure before `manifest_write` lands, call `abort_cow_flush()` to
   restore captured WAL ops and reclaim uncommitted allocations while leaving
   the active on-disk manifest untouched.

### Crash recovery and formal model

`Mdb::recover` checks both `MZMD` slots (magic, `FORMAT_VERSION`, CRC32), picks
the newest valid slot by `manifest_gen`, and replays valid `MDBW` frames newer
than `wal_checkpoint_seq`. `models/mdb.qnt` models `clientPut`, `flushWal`,
`prepareCowFlush`, `completeCowFlush`, `abortCowFlush`, `crashMidCow`, and
`recover` under `AllInvariants`.

## 4. Minimal Rust example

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
    // Caller writes & syncs all `cow.page_writes`, THEN writes & syncs `cow.manifest_write`.
    db.complete_cow_flush(cow.new_checkpoint_seq);
}
# Ok::<(), std::io::Error>(())
```

## 5. Key invariants & limits

- **Fixed geometry:** `PAGE_SIZE = 4096`, `FORMAT_VERSION = 1`,
  `EMPTY_PAGE = u32::MAX`, `PAGE_HEADER_LEN = 24`, `WAL_HEADER_LEN = 24`.
- **Key and entry limits:** `MAX_KEY_LEN = 512` bytes,
  `MAX_LEAF_ENTRY_BYTES = (PAGE_SIZE - PAGE_HEADER_LEN) / 2`.
- **Safe rollback on split errors:** `PageCache::restore_entry` restores exact
  prior `CacheEntry` state (including `mut_seq` and dirty flag) when a
  multi-page split fails (e.g., `StorageFull`).
- **Page reuse exclusion:** The 64-bit word-parallel `BitSet` allocator skips
  `committed_pages`, `pending_pages`, `uncommitted_pages`, and cached pages
  until after a durable manifest flip.
- **WAL ring full:** When `prepare_wal_flush_checked()` returns
  `WalFlushPrep::Full`, callers must complete a CoW checkpoint before emitting
  more WAL frames.
