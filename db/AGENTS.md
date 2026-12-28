# Agent Editing Rules

This repository lives in `/home/mtanski/projects/morzedb` and consumes
`morze` libraries from `/home/mtanski/projects/morze`.

## Never edit files via shell
Do NOT use `sed -i`, python heredocs, `tee`, or any other shell mechanism
to modify file contents. Use only the `edit_file` and `write_file` tools.

## Use a worktree for diagnostic modifications
During reviews or debugging, never patch files in the main checkout -- not even
temporarily (test tweaks, repro probes, stderr capture). Create a throwaway
`git worktree` (`git worktree add /tmp/morzedb-probe <commit>`) and make the
change there. The main working tree must only receive intentional deliverables.

## edit_file discipline
- Re-read the target region in the same turn immediately before each edit.
- Keep `Target` short (<= 5 lines) and unique, copied byte-for-byte from the
  last read output.
- If an edit fails to match, re-read the file before retrying. Do not guess.

## Run tests, benchmarks, Bazel, and Quint under caps & timeouts
- Every test run, benchmark, server process, Bazel test, and Quint run goes
  through `scripts/capped.sh` (or `../morze/scripts/capped.sh`) wrapped in
  `timeout <secs>` so a deadlocked process never hangs indefinitely:
  - Cargo tests: `timeout 240 ../morze/scripts/capped.sh -m 6G -- cargo test --workspace --offline`
  - Bazel tests: `timeout 240 ../morze/scripts/capped.sh -m 6G -- bazel test --jobs=4 --test_output=errors //...`
  - Quint models: `timeout 120 ../morze/scripts/capped.sh -m 4G -- ./scripts/quint.sh`
- `cargo build`/`check`/`clippy` do not need `capped.sh`; anything that
  executes project code does. Never widen a memory limit to hide a runaway
  allocation.
- Rebuild `target/{debug,release}` binaries before running e2e suites that
  spawn them.

## Hot-path discipline (shared-nothing, no mutexes)
- Core crates (`morzedb-turso-lsm`, `morzedb-sql`, `morzedb-proto`) stay
  pure synchronous sans-IO Rust (zero Tokio, zero C FFI, zero fibers).
- `mdnode` lane reactor threads run RPC handlers on pooled `reactor::Fiber`s.
  Do NOT put `Mutex`, `RwLock`, or cross-thread atomics on lane hot paths.
- Never hold `&mut` or `RefMut` borrows to lane/shard state across any
  `FiberApi` yield point.
- Do NOT run synchronous `std::fs` I/O, disk/database commits, or blocking
  RPCs on attached lane reactor threads. Verify with
  `scripts/check-hotpath-syscalls.sh`.
- Do NOT use `eprintln!` inside lane reactor loops.
- Do NOT rely on a multi-millisecond `io_uring::wait` timeout to observe
  `rtrb` pushes from sibling lanes or background workers. Pair lock-free
  queues with an `eventfd` wakeup doorbell + Dekker `sleeping` flag (or a
  short adaptive busy-poll window before parking).
- Validate untrusted lengths and checksums before allocating on wire or WAL
  ingress.

## Cross-repo & wire hygiene
- Use pure binary codecs for `morze` types (`morze_log::encode_manifest`,
  `morze_lsm::LsmManifest`, `Anchor::load`). Do NOT call `serde_json` on
  cross-repo `morze` types (`LogManifest`, `ClusterMap`, `Anchor`): Bazel
  keeps separate `crate_universe` hubs and fails with duplicate `serde_core`
  trait identities.
- Always run `scripts/gen-capnp.sh` after editing `proto/morzedb_rpc.capnp`
  and verify `//crates/proto:morzedb_rpc_capnp_drift_test`.

## Recurring Pitfalls (Never Repeat)
- **Durability ordering & fail-closed GC:** Validate invariants first (e.g.,
  check `Catalog` before mutating SQLite/CFs), then persist/CAS durable state
  (`LsmManifest` + `ShardZero` `MZR2`), then commit in-memory state, and only
  then enqueue/delete obsolete chunks (gated on durable root commit). GC and
  inventory paths must fail closed on unreachable/`Down` peers, corrupt state,
  or missing `TempPinTable`/outbox barrier state.
- **Safe concurrent state transitions:** Never snapshot-and-overwrite a whole
  shared struct across I/O (patch only owned fields on commit). Never replace
  a live `LsmEngine` while memtables, overlays, or uncommitted `DropCf`s
  exist (`replace_manifest_preserve_memtables`). Serialize in-process CAS
  callers sharing one handle (`persist_mu` -> `inner`).
- **Production-safe defaults & no silent shortcuts:** `Default` configs must
  be safe for production (tests override to `0`/in-memory, never vice versa).
  Never leave ignored `let _ = param;` arguments or swallow errors on
  state-mutating calls. Do not satisfy a hot-path feature with a
  background-only or Cargo-only shortcut without reporting the gap honestly.
- **Modularity, reuse & CLI/API consistency:** Split files before
  ~1,000-1,500 lines instead of appending new subsystems to monoliths. Reuse
  or extract shared helpers (`now_ms`, SQL comment stripping, `ClusterMetaStore`
  test harnesses) before writing duplicates. Name tests by subsystem/behavior
  (never `phase*`/`wave*`). Keep CLI flags consistent across binaries
  (`--cnode-anchor <path>`, `--cnode-peers <[id=]addr,...>`,
  `MORZEDB_AUTH_TOKEN`, `--flag=value`, exit code `2` on usage errors) and use
  `Duration` (not raw `u64` ms) in public Rust APIs.
- **Never shrug off a flake:** Never dismiss a test failure that passes on
  rerun as transient/unrelated. Root-cause it and verify the fix with a
  5-10x repeat loop before moving on.

## Testing, Fuzzing & Clean Commits
- Add unit, adversarial/negative (truncated/oversized frames, skewed clocks
  `u64::MAX`, stale epochs/leases, unauthorized peers, burst overload),
  mid-operation fault-injection, and deterministic seeded fuzz tests for
  codecs, state machines, and storage invariants.
- Force edge cases with tiny limits (`max_open_shards`, tiny block caches) and
  256-carry `u128` pagination boundaries.
- Update Quint models (`models/`) whenever changing state machines, split/GC
  ordering, or leader election protocols.
- Keep all code, comments, and docs 100% ASCII with LF line endings.
- Never commit `REVIEW.md` or `TODO.md`.
- Write clean commit messages describing the actual change (no internal
  tracking labels such as `Wave`, `P0`-`P3`, `Tier`, or `N1`-`N9`).
