# shinkansen Agent Rules

Follow the repo-root [AGENTS.md](../AGENTS.md) rules plus these `shinkansen`-specific requirements.

## Hot-path discipline
- Keep the reactor and bearer hot paths zero-lock and zero-alloc.
- Never add `Mutex`, `RwLock`, or unnecessary heap allocations on the
  per-packet send/recv/dispatch path.

## Single-port multi-lane steering contract
- Both `SO_ATTACH_REUSEPORT_CBPF` (`reuseport_bpf.rs`) and `XskMapProgram`
  (`af_xdp_bearer.rs`) must steer on `udp_payload[16] & (K - 1)` -- the low byte
  of `WireHeader::session_id` (bytes `16..24`).
- If `WireHeader` layout changes, update both BPF programs and their steering
  tests in the same change.

## Required checks
- Crate suite: `scripts/capped.sh -m 4G -- cargo test --manifest-path shinkansen/Cargo.toml`
- Protocol/window changes: run `bash scripts/sim.sh`
- Perf gate: `bash scripts/lane-ceiling.sh mem-4k mem-1m afxdp` and verify
  `failed=0`, `rx_errors=0`, `tx_failed=0`.
