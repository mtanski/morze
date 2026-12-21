# Scan-Resistant S3-FIFO Cache (`morze-cache`)

`blocks/cache` provides `S3FifoCache<K, V>` (`blocks/cache/src/lib.rs`), a generic zero-`unsafe` S3-FIFO slab cache with a bounded ghost FIFO queue.

## Features

- **O(1) intrusive slab queues:** Evictable entries live in `small` (~10% of weight) and `main` (~90% of weight) FIFO queues with a 2-bit saturating hit frequency counter (`MAX_FREQ = 3`). Hits increment a single byte with zero heap allocations or list relinking.
- **Count-weighted and byte-weighted:** `S3FifoCache::new(max_entries)` tracks entries with unit weight (used by `blocks/mdb`), while `S3FifoCache::with_capacities(max_weight, ghost_cap)` supports byte-weighted block caches.
- **Pinned entries:** Dirty or in-use entries can be pinned (`insert_pinned`, `pin`) outside eviction queues and returned to `main` via `unpin_to_main`. `evict_except` and `insert_evictable_except` also support caller-defined temporary protection predicates.
- **Ghost readmission:** Entries evicted from `small` without hits are recorded in a bounded ghost FIFO queue so a second access promotes them directly to `main`.
