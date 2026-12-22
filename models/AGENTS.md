# models Agent Rules

Follow the repo-root [AGENTS.md](../AGENTS.md) rules plus these formal-model requirements.

## Keep models aligned with code
- `models/shinkansen/`: transport, session window, slot-leak, and protocol specs.
- `models/snode/`: storage specs (e.g., `extent_store.qnt` covering shards,
  lanes, restart resharding, `UnitManager`, discard/free, and `EpochFence`).
- Update the matching Quint spec whenever changing a modelled state machine or
  durability invariant.

## Required checks
- Run `quint parse`, `quint typecheck`, and
  `quint run --invariant=AllInvariants` on every modified spec.
