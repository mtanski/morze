# snode Agent Rules

Follow the repo-root [AGENTS.md](../AGENTS.md) rules plus these `snode`-specific requirements.

## Zero-mutex lane-owned backends
- Every `FsBackend` used on a lane thread (`DiskFs`, `ExtentFs`, `SharedHddFs`)
  must be lock-free on the hot path: use `UnsafeCell` + `unsafe impl Sync`
  (one instance per lane), never `Mutex` or `RwLock`.
- Reuse scratch buffers in `drain_completions_into` and `harvest_inner`.

## `laneio`-attached contract
- When `lane_attached()` is `true`, `flush()`, `quiesce()`,
  `has_completions()`, `submit_*`, and `drain_completions_into()` must be
  strictly non-blocking.
- Call `submit_pending_now()` (and harvest completions) in attached `flush()` —
  never call blocking `sync()`.
- Always verify `lane_flush_failed=0` in server logs after benchmark runs.

## Benchmarking & memlock
- Multi-lane `ReadFixed` pools pin `~8192 kB` per lane (`VmPin` in
  `/proc/<pid>/status`). Because default `ulimit -l` is `8192` KiB, launch
  multi-lane `snode` with:
  ```bash
  sudo -n systemd-run --scope -q -p MemoryMax=4G -p MemorySwapMax=0 -p OOMPolicy=kill \
    prlimit --memlock=unlimited -- taskset -c <cpus> ./target/release/snode ...
  ```
- Confirm `VmPin` scales as `~8192 kB * K` for `--lanes K`.
- Always pass `--get-only` with `snode-bench --range-read` so populated 4 MiB
  chunks on `/dev/nvme0n1p4` are not overwritten by PUTs.
- Keep `--clients` a multiple of `--lanes K` so sessions distribute evenly.

## Required checks
- Unit tests: `scripts/capped.sh -m 4G -- cargo test --manifest-path snode/Cargo.toml --lib`
- Single-lane ceiling: `bash scripts/lane-ceiling.sh`
- Multi-lane sweeps: run real `snode` + `snode-bench` (`--mem` and
  `--extent-device /dev/nvme0n1p4`) with `failed=0`.
