# Scan-Resistant S3-FIFO Cache (`morze-cache`)

`blocks/cache` provides `S3FifoCache<K, V>` (`blocks/cache/src/lib.rs`), a
generic zero-`unsafe` S3-FIFO cache built on intrusive slab FIFO queues and a
bounded ghost queue.

## 1. When to use

- Caching fixed-count metadata pages (`blocks/mdb` `PageCache` uses
  `S3FifoCache::new(max_entries)` with unit weight).
- Caching variable-size byte payloads such as SSTable blocks (`blocks/lsm`
  wraps `S3FifoCache` with dual count/byte limits).
- Keeping dirty or in-flight entries pinned outside eviction until flushed.

## 2. Why This (and Not X)

- **S3-FIFO vs LRU:** LRU promotes on every hit via doubly linked list
  relinking (pointer chasing and lock contention when shared) and thrashes
  under sequential scans. S3-FIFO puts new entries in a small (~10%) FIFO queue,
  tracks hits with a 2-bit saturating byte (`MAX_FREQ = 3`), and evicts
  one-hit-wonder scans immediately while keeping hot items in `main` (~90%).
- **Index-based slab vs `unsafe` intrusive pointers:** Using `Vec<CacheNode>`
  indices and a `free` list gives O(1) queue ops with zero `unsafe` code.
- **No internal mutex vs `Mutex<Cache>`:** Lanes own their cache instances
  directly with zero atomic overhead or cross-thread contention.

## 3. Core concepts

- **Three states**:
  - `small` (~10% of `max_weight`): admission FIFO for newly seen keys.
  - `main` (~90% of `max_weight`): promotion FIFO for keys hit in `small` or
    readmitted from `ghost`.
  - `ghost`: bounded FIFO set of keys recently evicted from `small` without a
    hit. A second access to a ghost key skips `small` and enters `main`.
  - `Queue::None` (pinned): excluded from eviction until `unpin_to_main` or
    `remove`.
- **Two admission modes**:
  - Automatic: `insert_evictable(key, val, weight)` and
    `insert_evictable_except(key, val, weight, keep_pinned)`.
  - Manual / dual-limit: `insert_without_evict` + `evict_one_unprotected` let
    callers enforce both entry count and byte budgets (for example, keeping a
    single oversized block cached after evicting prior entries).
- **Hit updates**: `get(&key)` increments `freq` up to `MAX_FREQ = 3` in place
  with zero allocations and no list relinking. `peek` / `peek_mut` inspect
  without touching `freq` or queue membership.

## 4. Minimal Rust example

```rust
use morze_cache::S3FifoCache;

// Count-weighted cache (unit weight = 1) with matching ghost cap.
let mut pages: S3FifoCache<u32, Vec<u8>> = S3FifoCache::new(64);
pages.insert_evictable(1, vec![0u8; 4096], 1);
assert!(pages.get(&1).is_some()); // bumps 2-bit freq counter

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

## 5. Key invariants & limits

- `max_weight` is clamped to at least `1`; `small_target(max_weight)` is
  `(max_weight / 10).max(1)` when `max_weight >= 2`, or `0` when
  `max_weight == 1`.
- `K` must be `Copy + Eq + Hash` (integer IDs, compact key structs).
- Pinned entries count toward `pinned_len()` / `pinned_weight()`, not
  `evictable_len()` / `evictable_weight()`. `evict_if_needed` only evicts
  until `evictable_weight() <= max_weight()`.
- `rekey(old_key, new_key)` preserves queue membership, pin state, weight, and
  hit frequency (useful when renaming a provisional entry after allocation).
- Zero `unsafe` code throughout `blocks/cache/src/lib.rs`.
