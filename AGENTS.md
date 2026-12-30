# Agent Editing Rules

This project lives in the repository root you were opened in
(a native-ext4 checkout). If a second copy of this tree exists
elsewhere on disk, it is a stale safety copy: do not edit or
build there. Follow these rules strictly:

## Never edit files via shell
Do NOT use `sed -i`, `Get-Content -replace`, `Set-Content`, python heredocs, `tee`, or any
other shell mechanism to modify file contents. Use only the `edit` and `write` tools.

Shell file-editing has already caused real damage here: PowerShell writes CRLF line
endings into these LF files, which then makes every subsequent `edit` fail to match.

## Use a worktree for diagnostic modifications
During reviews or debugging, never patch files in the main checkout -- not even
temporarily (test tweaks, repro probes, stderr capture). Create a throwaway
`git worktree` (`git worktree add /tmp/morze-probe <commit>`) and make the
change there, or run subagents with `isolation: "worktree"`. The main working
tree must only ever receive intentional deliverables. The only standing
exception is the untracked local `REVIEW.md` review document.

## Paths
Use paths relative to the repository root (or the session
workdir) in shell commands. Windows-style paths (`C:\...`) and
PowerShell cmdlets are wrong here -- the shell is bash on WSL2.
Cargo builds share one target dir on disk, `<repo>/target` (see
`justfile` for the default; override `CARGO_TARGET_DIR` freely; do not
put it on a tmpfs).

## edit tool discipline
- Re-`read` the target region in the same turn immediately before each `edit`.
- Keep `oldString` short (<= 5 lines) and unique; include surrounding context only as
  needed to disambiguate.
- Never reconstruct `oldString` from memory or from a summary -- copy it exactly from
  the last `read` output, byte for byte.
- For ASCII-table markdown or long wrapped lines, prefer `write` (full file) or
  split the edit into smaller unique chunks.
- If an `edit` fails to match, `read` the file again before retrying. Do not guess.

## Run tests and benchmarks under a memory cap
EVERY test run, benchmark and server process goes through
`scripts/capped.sh`: `scripts/capped.sh [-m <limit>] -- <command>...`
(for example `cd snode && ../scripts/capped.sh -m 4G -- cargo test`,
or `scripts/capped.sh -m 6G -- ./target/release/snode ...`). It puts the
command in its own cgroup with a hard `MemoryMax`, no swap, and
`memory.oom.group`: a runaway process is killed there and only there.
`cargo build`/`check`/`clippy` do not need it; anything that EXECUTES
project code does, including the examples.

A test binary that grew to 23 GiB once OOM-killed the whole session.
Never run project code bare, and never widen a
limit to make a failing run pass: report the failure.
Wrap test, benchmark, and server commands in `timeout <secs>` (e.g.
`timeout 180 ./scripts/capped.sh -m 4G -- ...`) so a deadlocked process cannot
hang indefinitely, and pass `--jobs=4` to `bazel test //...`.

## Hot-path discipline (shared-nothing, no mutexes)
- Do NOT put `Mutex`, `RwLock`, or cross-thread atomics on per-lane hot paths.
  Lane-owned state uses `UnsafeCell` + `unsafe impl Sync` (one instance per
  lane thread, mirroring `ExtentFs`). Use lock-free `rtrb` SPSC
  rings for background-thread handoff (e.g., `UnitManager`).
- Do NOT run synchronous disk or database calls (`redb::WriteTransaction::commit`,
  `pread64`, `pwrite64`, `fsync`, `fdatasync`) on attached lane reactor threads.
  Verify with `scripts/check-hotpath-syscalls.sh`.
- Always audit subagent `git diff`s on hot paths before declaring a phase complete.
- Optimize reads first and develop/test write paths on `tmpfs` before running
  final validation benchmarks on raw NVMe hardware.
- Do NOT allocate a fresh `Vec` per round or per op on hot paths. Reuse
  scratch buffers (`poll_completions_into`, `poll_read_completions_into`,
  `drain_completions_into`).
- Do NOT rely on a multi-millisecond `io_uring::wait` timeout to observe
  `rtrb` pushes from sibling lanes or background workers. Pair lock-free
  queues with an `eventfd` wakeup doorbell + Dekker `sleeping` flag (or a
  short adaptive busy-poll window before parking).
- Use `reactor::{WakeDoorbell, WakeChannel, LaneMesh, LaneBroadcast, LaneCell, LaneQueue}`
  as the standard cross-thread/lane-local primitives; never hand-roll `rtrb`+`eventfd`
  or `UnsafeCell` queues, and never add `Mutex`/`RwLock`/`Condvar` in server crates.
- **Session-level auth (zero per-op hot-path auth):** Authenticate once at
  session/connection establishment (`shinkansen` `Frame::Hello` handshake or
  `morze_auth::ConnectionAuthMiddleware::authenticate_session`) and cache a
  `Copy` `AuthenticatedSession` capability bitmask. Do NOT wrap every RPC in
  a per-op auth envelope, allocate `Principal`/`Resource` strings, or
  re-verify credentials on every op on `snode`, `cnode`, `lfsnode`, or
  `dbnode` hot paths; per-op checks must be O(1) integer/bitmask checks only.

## Deliverables vs. harnesses
- Harnesses, tests, models, and microbenchmarks validate the deliverable -- they
  are NOT the deliverable. Always wire new features end-to-end into the real
  binaries (`snode`, `snode-bench`, `snode-fsck`).
- Delete superseded prototypes once the real path replaces them.
- Keep local review notes (`/REVIEW.md`) untracked and out of git history.

## Performance regression gate
- Benchmark before and after any hot-path change using the real binaries
  (`scripts/lane-ceiling.sh` and multi-lane `snode` + `snode-bench`).
- Report ops/s, GB/s, p99 latency, and error counts (`failed`, `rx_errors`,
  `tx_failed`, `lane_flush_failed`) honestly. Never silently regress.

## Harnesses, models & hardware safety
- Add unit tests, torture/chaos tests, and update Quint models (`models/`)
  whenever changing state machines, durability ordering, or wire protocols.
- Never touch any raw block device other than `/dev/nvme0n1p4`. Always verify
  `findmnt /dev/nvme0n1p4` is empty before writing, and keep SSD writes
  minimal (populate once, then use `--get-only`).

## Recurring Pitfalls (Never Repeat)
- **No test-only features:** Do not mark a feature done or claim it shipped in
  docs until a production binary calls it and an e2e test exercises it.
- **Validate before allocating on network ingress:** Authenticate/allow-list the
  sender and clamp untrusted lengths against explicit constants before
  `Vec::with_capacity` / `vec![0; n]`; use bounded channels (`sync_channel` +
  `try_send`) for incoming RPC frames.
- **Numeric indexed pagination only:** Never sort `[u8; 16]` little-endian IDs
  bytewise (skips across 256-carry boundaries) and never materialize+sort a full
  pool/directory per page. Maintain a sorted `BTreeSet`/`BTreeMap` keyed by
  native `u128` and bound paginated queries by cursor + `limit`.
- **No swallowed errors or `eprintln!` on lane threads:** Surface errors via
  atomic metrics + state flags (or shard eviction/reopen), never `eprintln!`
  inside a lane reactor loop.
- **No backwards-compatibility shims:** This is a pre-release single-author
  project with no backwards-compatibility requirement. Never add legacy format
  decoders (`v1` alongside `v2`, `MTP1` alongside `MTP2`), legacy KV key read
  fallbacks, or deprecated compatibility wrappers -- replace formats, keys, and
  callers cleanly in place.
- **Cap'n Proto build-time generation:** Cap'n Proto Rust bindings are
  generated at build time by Cargo (`build.rs`) and Bazel
  (`capnp_rust_library`) -- never check generated `*_capnp.rs` files into git.
- **Clean commit messages:** Never put internal tracking labels (`Wave 1/2/3`,
  `P0`-`P3`, `Tier A`/`B`, `REVIEW.md`, `N1`-`N9`) in commit messages or public
  docs; describe the actual change.
- **Avoid stale-binary e2e flakes:** Prefer `bazel test --config=e2e //:e2e`.
  When running `cargo test` for e2e suites that spawn `target/{debug,release}`
  binaries, rebuild those binaries first.
- **Durability ordering & fail-closed GC:** Validate invariants first, then
  persist/CAS durable state, then commit in-memory state, and only then
  enqueue/delete obsolete chunks (gated on durable root commit). GC and
  inventory paths must fail closed on unreachable/`Down` peers or missing
  pin/barrier state.
- **Safe concurrent state transitions:** Never snapshot-and-overwrite a whole
  shared struct across I/O (patch only owned fields on commit). Never replace
  a live `LsmEngine` in place while memtables, overlays, or uncommitted
  `DropCf`s exist. Serialize in-process CAS callers sharing one handle.
- **Production-safe defaults & no silent shortcuts:** `Default` configs must
  be safe for production (tests override to `0`/in-memory, never vice versa).
  Never leave ignored `let _ = param;` arguments or swallow errors on
  state-mutating calls. Do not satisfy a hot-path feature with a
  background-only or Cargo-only shortcut without reporting the gap honestly.
- **Modularity, reuse & CLI/API consistency:** Split files before
  ~1,000-1,500 lines instead of appending new subsystems to monoliths. Reuse
  or extract shared helpers (`now_ms`, test harnesses, codecs) before writing
  duplicates. Name tests by subsystem/behavior (never `phase*`/`wave*`). Keep
  CLI flags consistent across binaries (`--cnode-anchor <path>`,
  `--cnode-peers <[id=]addr,...>`, env-var auth tokens, `--flag=value`, exit
  code `2` on usage errors) and use `Duration` (not raw `u64` ms) in public
  Rust APIs.
- **Never shrug off a flake:** Never dismiss a test failure that passes on
  rerun as transient/unrelated. Root-cause it and verify the fix with a
  5-10x repeat loop before moving on.

## Testing, Fuzzing & Hardware Emulation
- **Adversarial & negative protocol tests:** Every RPC handler, wire codec, and
  state machine must test malformed/truncated/oversized frames, skewed clocks
  (`now_ms = u64::MAX`), unauthorized/spoofed peers, stale epochs/leases,
  `< r_quorum` replies, and burst overload (> channel capacity).
- **Mid-operation fault injection:** Inject errors mid-op (`ENOSPC`/`StorageFull`
  during B-tree splits, `WouldBlock` mid-WAL-batch, CoW flush abort after
  concurrent WAL writes, `EINTR`/I/O error mid-DMA batch, failed `unlink` before
  `resume_pending_gc`).
- **Force edge cases with tiny limits & non-multiple shapes:** Test eviction with
  tiny limits (`max_cached_inodes: Some(4)`, tiny `PageCache`/`BlockCache`),
  test EC/ULRC with non-multiple shapes (`k % l != 0`, e.g. `4:3:1`, `1:2:1`)
  and 16B-unaligned buffers, and test pagination across 256-carry `u128`
  boundaries.
- **Faithful hardware emulators:** Mocks must model real hardware quirks (e.g.
  `MockRdmaBackend` returns `0` / undefined `byte_len` on `RDMA_WRITE` like
  `mlx5`/`irdma` and supports fault injection for `WrFlushErr` and corrupt
  `byte_len`; storage mocks support `ENOSPC`/`EOPNOTSUPP`/`WouldBlock`/`EINTR`).
- **Deterministic seeded fuzzing & release-mode safety checks:** Add
  deterministic seeded fuzz tests (bounded iterations under `scripts/capped.sh`)
  for wire decoders, B-tree/LSM/log state machines, and EC codecs; use `assert!`
  (not `debug_assert!`) for any safety-critical bounds or re-entrancy check.
