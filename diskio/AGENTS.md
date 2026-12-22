# diskio Agent Rules

Follow the repo-root [AGENTS.md](../AGENTS.md) rules plus these `diskio`-specific requirements.

## Hot-path discipline
- No `Mutex`, `RwLock`, or `eprintln!` on lane read/write hot paths.
- Reuse scratch `Vec`s in `poll_completions_into` and
  `poll_read_completions_into` -- do not allocate per round.
- Zero `morze-mdb` synchronous disk I/O on lane hot paths: serve metadata
  lookups from the lane-private RAM index and commit metadata updates off-lane.
- Use zero-copy `Bytes::from_owner(FixedBufOwner / AlignedOwner)` on reads.
- Use `reactor::WakeDoorbell` (`eventfd` + Dekker `sleeping` flag) with
  `reactor::wake_channel` SPSC channels so parked lanes wake immediately
  on unit grants and reclaim requests.
- Guard blocking `BlockDevice` entry points (`open`, `read_exact_at`,
  `write_all_sync`, `write_batch`, `sync`, `wait_completions`) with
  `reactor::assert_not_in_reactor_lane`.

## Durability & crash-safety invariants
- Enforce `data_fsync -> morze-mdb commit` ordering.
- Never return a unit to the free pool if a transient `discard_range` error
  occurs; only permanent errors (`Unsupported`/`EOPNOTSUPP`/`EINVAL`) disable
  discard and recycle units.
- Respect the 90% metadata headroom floor (block creates, allow deletes).

## Required tests & hardware safety
- Unit tests: `scripts/capped.sh -m 4G -- cargo test --manifest-path diskio/Cargo.toml --lib`
  - If shell `ulimit -l` is `8192` KiB, parallel tests can race for memlock; run
    `device::tests::read_fixed_hit_path_and_bytes_match` with `-- --test-threads=1`
    or under `prlimit --memlock=unlimited`.
- Torture tests: `scripts/capped.sh -m 4G -- cargo test --manifest-path diskio/Cargo.toml --test extent_torture`
- Raw block device tests: ONLY `/dev/nvme0n1p4`, verify `findmnt /dev/nvme0n1p4`
  is empty before writing, and minimize SSD writes.
