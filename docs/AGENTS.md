# docs Agent Rules

Follow the repo-root [AGENTS.md](../AGENTS.md) rules plus these documentation standards.

## Writing style
- Explain *why* first before detailing *what* or *how*.
- Keep prose concise and human-readable.
- Do not keep retired protocol sections in active docs (git history preserves
  them).

## Diagrams
- Use Mermaid `packet-beta` diagrams for wire and metadata layouts.
- Use ASCII diagrams when Mermaid produces poor layouts.
- Validate Mermaid syntax so GitHub renders every diagram cleanly.

## Gate & Organization Rules
- **ASCII + LF gate:** Keep every doc 100% ASCII with LF line endings (no
  em-dashes, curly quotes, or Unicode arrows/box-drawing chars). Run
  `scripts/capped.sh -m 4G -- bazel test --config=integration //shinkansen:docs`
  after any doc edit or move.
- **Delete superseded docs outright:** Remove retired files (do not keep them
  for historical context) and update `docs/README.md` + citations in the same
  commit.
- **Directory placement:** Put system/daemon designs in `docs/architecture/`,
  crate internals in `docs/blocks/`, transport/RDMA/AF_XDP/simulator in
  `docs/network/`, reactor/durability in `docs/reactor/`, and
  contributor/client/sizing/perf docs in `docs/guides/`. Never create a flat
  catch-all `docs/design/` directory.
- **Sync docs with code changes:** Update docs and doc comments in the same
  commit as KV key renames, default threshold changes, eviction algorithm
  changes, or wire-format changes.
