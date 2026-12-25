# lfsnode Agent Rules

Follow the repo-root [AGENTS.md](../AGENTS.md) rules plus these metadata-server standards.

## Lane & LSM Rules
- Never run blocking `SnodeClient` compaction or RPC loops on the lane reactor
  thread; offload compaction to the background control thread via lock-free
  `rtrb` (`ControlCmd::CompactLsm` / `ControlEvent::LsmCompacted`).
- Zero `String` allocation on hot-cache hits (`lookup_cached_hit` /
  `dirent_refs`), and gate CLOCK tracking behind `max_cached_inodes.is_some()`.
- Never evict cold entries while `lsm_degraded` is true or
  `lsm.memtable_len() > 0`; surface mirror failures via metrics and shard
  eviction/reopen rather than swallowing them.
- When recycling a freed slot in `HotCache` CLOCK, advance the hand past the
  refilled slot so freshly inserted entries are never the immediate eviction
  victim.
