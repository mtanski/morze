# models Agent Rules

Follow the repo-root [AGENTS.md](../AGENTS.md) rules plus these formal-model requirements.

## Keep models aligned with code
- `models/shinkansen/`: transport, session window, slot-leak, and protocol specs.
- Update the matching Quint spec whenever changing a modelled state machine or
  durability invariant.

## Required checks
- Run `quint parse`, `quint typecheck`, and `quint run` on every modified spec
  (use `--invariant=AllInvariants` for specs that define it; `models/shinkansen/`
  specs use their own named invariants via `scripts/quint.sh`).
