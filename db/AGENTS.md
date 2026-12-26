# Agent Editing Rules

This repository lives in `/home/mtanski/projects/morzedb` and consumes
`morze` libraries from `/home/mtanski/projects/morze`.

## Never edit files via shell
Do NOT use `sed -i`, python heredocs, `tee`, or any other shell mechanism
to modify file contents. Use only the `edit_file` and `write_file` tools.

## Run tests and benchmarks under a memory cap
Every test run, benchmark, and server process goes through
`scripts/capped.sh`: `scripts/capped.sh [-m <limit>] -- <command>...`.
Never run project code bare, and never widen a limit to hide a runaway
allocation.

## Hot-path discipline (shared-nothing, no mutexes)
- Core crates (`morzedb-turso-lsm`, `morzedb-sql`, `morzedb-proto`) stay
  pure synchronous sans-IO Rust (zero Tokio, zero C FFI, zero fibers).
- `mdnode` lane reactor threads run RPC handlers on pooled `reactor::Fiber`s.
  Do NOT put `Mutex`, `RwLock`, or cross-thread atomics on lane hot paths.
- Never hold `&mut` or `RefMut` borrows to lane/shard state across any
  `FiberApi` yield point.
- Do NOT run synchronous disk or database commits on lane reactor threads.
- Do NOT use `eprintln!` inside lane reactor loops.
- Validate untrusted lengths and checksums before allocating on wire or WAL
  ingress.

## Testing & clean commits
- Add unit, adversarial/negative, fault-injection, and seeded oracle fuzz
  tests for codecs, state machines, and storage invariants.
- Keep all code, comments, and docs 100% ASCII with LF line endings.
- Never commit `REVIEW.md` or `TODO.md`.
- Write clean commit messages describing the actual change (no internal
  tracking labels).
