# diskio Agent Rules

Follow the repo-root [AGENTS.md](../AGENTS.md) rules plus these `diskio`-specific requirements.

## Hot-path discipline
- No `Mutex` or `RwLock` on lane read/write hot paths.
- Reuse scratch `Vec`s in `poll_completions_into` and
  `poll_read_completions_into` — do not allocate per round.
- Zero `redb` transactions on reads: serve metadata lookups from the
  lane-private RAM index.
- Use zero-copy `Bytes::from_owner(FixedBufOwner / AlignedOwner)` on reads.

## Durability & crash-safety invariants
- Enforce `data_fsync -> redb commit` ordering.
- Never return a unit to the free pool if `discard_range` returns an error.
- Open `redb` shards with `set_check_integrity_on_open(true)`.
- Respect the 90% metadata headroom floor (block creates, allow deletes).

## Required tests & hardware safety
- Unit tests: `scripts/capped.sh -m 4G -- cargo test --manifest-path diskio/Cargo.toml --lib`
  - If shell `ulimit -l` is `8192` KiB, parallel tests can race for memlock; run
    `device::tests::read_fixed_hit_path_and_bytes_match` with `-- --test-threads=1`
    or under `prlimit --memlock=unlimited`.
- Torture tests: `scripts/capped.sh -m 4G -- cargo test --manifest-path diskio/Cargo.toml --test extent_torture`
- Raw block device tests: ONLY `/dev/nvme0n1p4`, verify `findmnt /dev/nvme0n1p4`
  is empty before writing, and minimize SSD writes.
