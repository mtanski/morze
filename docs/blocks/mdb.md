# `blocks/mdb`: Sans-IO CoW B+Tree and Delta WAL

`blocks/mdb` (`morze-mdb`) is a pure-Rust, sans-IO per-shard metadata engine.
It owns no threads, sockets, or file handles; callers drive reads, WAL writes,
and Copy-on-Write (CoW) checkpoint flushes asynchronously by executing the
returned byte-range descriptors.

## 1. On-Disk Shard Region Layout

Each shard owns a contiguous byte region `[0 .. region_len)` aligned to 4 KiB
(`PAGE_SIZE = 4096`), validated and computed by `ShardLayout::from_region`:

| Range | Region | Magic / Format |
| --- | --- | --- |
| `MANIFEST_A_OFFSET` (`0 .. 4096`) | Manifest A | `MZMD` (`MANIFEST_MAGIC`), CRC32 |
| `MANIFEST_B_OFFSET` (`4096 .. 8192`) | Manifest B | `MZMD` (`MANIFEST_MAGIC`), CRC32 |
| `wal_offset .. wal_offset + wal_len` | Delta WAL ring | `MDBW` (`WAL_MAGIC`), 4 KiB-aligned frames, CRC32 |
| `pages_offset .. region_len` | CoW B+Tree page area | `MZPG` (`PAGE_MAGIC`), 4 KiB pages, CRC32 |

- `FORMAT_VERSION = 1`.
- `EMPTY_PAGE = u32::MAX` denotes an empty tree root or empty free list.
- `ShardLayout::page_dev_off(page_id)` computes the shard-relative byte offset
  of a B+Tree page (`pages_offset + page_id * PAGE_SIZE`).

## 2. Core Modules

- `blocks/mdb/src/lib.rs`: `Mdb` state machine, `ShardLayout`, `GetResult`,
  `WalFlush`, `WalFlushPrep`, `CowFlush`, word-parallel 64-bit `BitSet` page
  allocator, CoW checkpointing, abort handling, and crash recovery.
- `blocks/mdb/src/manifest.rs`: dual A/B `MZMD` manifest slots (`Manifest`,
  `ManifestSlot`, `MANIFEST_A_OFFSET`, `MANIFEST_B_OFFSET`, `MANIFEST_MAGIC`).
  Each manifest records `manifest_gen`, `root_page`, `wal_checkpoint_seq`,
  `wal_tail_off`, `free_list_head`, and a CRC32 over `[0..40]`.
- `blocks/mdb/src/page.rs`: `MZPG` leaf and internal B+Tree node encoding
  (`Page`, `NodeKind`, `PAGE_MAGIC`, `PAGE_HEADER_LEN = 24`,
  `PAGE_BODY_CAPACITY = PAGE_SIZE - PAGE_HEADER_LEN`, `MAX_KEY_LEN = 512`,
  `MAX_LEAF_ENTRY_BYTES = PAGE_BODY_CAPACITY / 2`).
- `blocks/mdb/src/wal.rs`: `MDBW` 4 KiB-aligned delta WAL framing (`WalOp`,
  `WAL_MAGIC`, `WAL_HEADER_LEN = 24`, `align_up_page`, `encode_batch`).
- `blocks/mdb/src/cache.rs`: lane-private, bounded S3-FIFO `PageCache` storing
  `CacheEntry` records (`page`, `dirty`, `oldest_wal_seq`, `mut_seq`).

## 3. S3-FIFO `PageCache`

`PageCache` wraps `morze_cache::S3FifoCache<u32, CacheEntry>` from
`blocks/cache/src/lib.rs`, a safe-Rust scan-resistant S3-FIFO cache over
intrusive slab queues:

- Clean pages sit in two O(1) FIFO queues (`small` ~10% and `main` ~90%) with a
  2-bit saturating hit counter (`MAX_FREQ = 3`). Hits increment `freq` in place
  with no heap allocations or list relinking.
- A bounded `ghost` FIFO tracks recently evicted page IDs so returning hot pages
  can be promoted directly into `main`.
- Dirty pages are pinned and never evicted until flushed cleanly.
- `PageCache::restore_entry` restores an exact prior `CacheEntry` (including its
  original `mut_seq` and dirty flag) so failed multi-page splits (for example,
  on `io::ErrorKind::StorageFull`) roll back cleanly without leaving partial
  mutations or stale sequence numbers.

## 4. Page Allocation

`Mdb` tracks committed on-disk pages in a dense 64-bit word-parallel `BitSet`
and scans forward from `alloc_cursor`, wrapping around the shard's `page_count`
region. Pages in `committed_pages`, `pending_pages`, `uncommitted_pages`, or
the live `PageCache` are excluded from reuse until safely reclaimed after a
durable manifest flip.

## 5. Two-Phase WAL and CoW Durability Ordering

### Delta WAL Flush

1. `prepare_wal_flush` / `prepare_wal_flush_checked` returns a `WalFlush` (or
   `WalFlushPrep::Empty` / `WalFlushPrep::Full`) containing a 4 KiB-aligned
   `MDBW` frame and its monotonic `seq`.
2. After the caller durably writes the frame, `commit_wal_flush(seq)` advances
   the durable WAL cursor. On write failure, `abort_wal_flush(seq)` restores the
   pending ops so they are retried in order.

### CoW Checkpoint Flush and Abort

1. `prepare_cow_flush` allocates fresh free pages without modifying any page
   referenced by the active manifest, snapshots dirty page `mut_seq` values, and
   returns a `CowFlush { page_writes, manifest_write, new_checkpoint_seq }`.
2. **Durability ordering:** the caller must write and sync every entry in
   `page_writes` *before* writing `manifest_write` to the inactive A/B manifest
   slot.
3. Once both phases are durable, `complete_cow_flush(new_checkpoint_seq)` flips
   `active_slot`, advances `manifest_gen` and `wal_checkpoint_seq`, marks
   unmodified written pages clean, and only then reclaims `superseded_pages`.
   Pages mutated after `prepare_cow_flush` remain dirty for the next flush.
4. If an I/O error occurs before `manifest_write` is committed,
   `abort_cow_flush()` clears in-flight CoW state, restores captured WAL ops,
   reclaims uncommitted allocations once unused, and keeps all committed pages
   referenced by the active on-disk manifest intact.

### Crash Recovery

`Mdb::recover` validates both `MZMD` manifest slots by magic, `FORMAT_VERSION`,
and CRC32, picks the newest valid slot by `manifest_gen`, and replays valid
`MDBW` WAL frames newer than `wal_checkpoint_seq`.

## 6. Formal Model

The durability state machine is modelled in [`models/mdb.qnt`](../../models/mdb.qnt),
covering `clientPut`, `flushWal`, `prepareCowFlush`, `completeCowFlush`,
`abortCowFlush`, `crashMidCow`, and `recover`, with `AllInvariants` verifying
that a valid manifest always exists, committed pages are never reclaimed while
referenced, in-flight CoW pages stay disjoint from committed and free pages,
checkpoint sequence never exceeds durable WAL sequence, and committed sequences
are never lost across recovery.
