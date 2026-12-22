# cnode Agent Rules

- **Memory cap:** Run all tests and binaries via `scripts/capped.sh -m 6G -- ...`.
- **No Tokio bloat:** `raft-rs` (`RawNode<RedbRaftStorage>`) is sans-IO; drive it via `shinkansen` RPCs.
- **Atomic Raft persistence:** Always commit `HardState`, log `Entry` appends/truncations, and `Snapshot` updates in a single `redb` write transaction.
- **Deterministic placement:** Ranked HRW must be pure, deterministic, and allocation-light.
- **Honest verification:** Add unit/recovery tests for state-machine apply, exact-once `ProposeEnvelope` replay, placement invariants, and `RedbRaftStorage` reopen recovery; keep Quint specs under `models/cnode/` in sync.
