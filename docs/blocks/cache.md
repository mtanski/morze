# Scan-Resistant S3-FIFO Cache (`morze-cache`)

`blocks/cache` provides `S3FifoCache<K, V>` (`blocks/cache/src/lib.rs`), a
generic S3-FIFO cache implemented without `unsafe` code on top of an
index-based slab FIFO queue and a bounded ghost queue.

## Description

`S3FifoCache` supports fixed-count metadata pages (as in `blocks/mdb`, where
`PageCache` calls `S3FifoCache::new(max_entries)` with unit weight) and
variable-size byte payloads such as SSTable blocks (as in `blocks/lsm`, which
enforces both count and byte limits). Dirty or in-flight entries can be pinned
so that eviction skips them until they are flushed.

S3-FIFO does not relink a doubly linked list on every cache hit. Unhit entries
are evicted from the small admission FIFO, preventing sequential scans from
thrashing the main queue. Reactor lanes own their cache instances directly
without an internal mutex, so cache lookups incur no atomic overhead or
cross-thread contention.

### Queues and States

Each entry resides in one of the following logical states:

- `small` (approximately 10% of `max_weight`): admission FIFO for newly seen
  keys.
- `main` (approximately 90% of `max_weight`): promotion FIFO for keys that were
  hit while in `small` or readmitted from `ghost`.
- `ghost`: bounded FIFO set of keys recently evicted from `small` without a
  hit. A second access to a key present in `ghost` skips `small` and enters
  `main` directly.
- `Queue::None` (pinned): excluded from eviction until `unpin_to_main` or
  `remove` is called.

### Admission Modes

- Automatic eviction: `insert_evictable(key, val, weight)` and
  `insert_evictable_except(key, val, weight, keep_pinned)` evict eligible
  entries until the configured weight budget is satisfied.
- Manual or dual-limit eviction: `insert_without_evict` and
  `evict_one_unprotected` allow callers to enforce both entry-count and byte
  budgets (for example, retaining a single oversized block after evicting prior
  entries).

### Hit Updates

Calling `get(&key)` increments a 2-bit saturating `freq` counter up to
`MAX_FREQ = 3` in place, with no heap allocations and no list relinking. The
`peek` and `peek_mut` methods inspect an entry without modifying `freq` or
queue membership.

## Examples

```rust
use morze_cache::S3FifoCache;

// Count-weighted cache (unit weight = 1) with matching ghost cap.
let mut pages: S3FifoCache<u32, Vec<u8>> = S3FifoCache::new(64);
pages.insert_evictable(1, vec![0u8; 4096], 1);
assert!(pages.get(&1).is_some()); // increments 2-bit freq counter

// Pin a dirty entry so eviction skips it until flushed.
pages.insert_pinned(2, vec![1u8; 4096], 1);
assert!(pages.is_pinned(&2));
assert!(pages.unpin_to_main(&2)); // moves back into evictable `main`

// Byte-weighted cache with explicit weight and ghost capacities.
let mut blocks: S3FifoCache<u64, Vec<u8>> =
    S3FifoCache::with_capacities(16 * 1024, 128);
blocks.insert_evictable(10, vec![0u8; 4096], 4096);
assert_eq!(blocks.evictable_weight(), 4096);
```

## Notes

- `max_weight` is clamped to at least `1`. `small_target(max_weight)` returns
  `(max_weight / 10).max(1)` when `max_weight >= 2`, or `0` when
  `max_weight == 1`.
- The key type `K` must implement `Copy + Eq + Hash` (integer identifiers or
  compact key structures).
- Pinned entries count toward `pinned_len()` and `pinned_weight()`, not toward
  `evictable_len()` or `evictable_weight()`. `evict_if_needed` evicts only
  until `evictable_weight() <= max_weight()`.
- `rekey(old_key, new_key)` preserves queue membership, pin state, weight, and
  hit frequency.
- Queue operations run in O(1) time using `Vec<CacheNode>` slab indices and a
  `free` list, with no `unsafe` code in `blocks/cache/src/lib.rs`.

## See Also

[shared-blocks.md](shared-blocks.md), [mdb.md](mdb.md), [lsm.md](lsm.md)
