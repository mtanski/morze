# docs Agent Rules

Follow the repository-root [AGENTS.md](../AGENTS.md) rules and the
documentation standards below.

## Writing Style (Linux `man-pages(7)` Conventions)

Before editing manuals in bulk, read the relevant installed Linux manual
pages for cadence and structure (`man 7 man-pages`, `man 7 epoll`, `man 7 tcp`,
`man 7 signal`, `man 5 ext4`, `man 2 read`, `man 8 mount`).

- **Complete declarative sentences:** Write short paragraphs of full English
  sentences. Avoid telegraphic bullet fragments and headline slogans such as
  "Zero locks", "Zero copies", "Zero allocations", or "zero-coordinator".
  State the mechanism directly (for example, "Lane threads acquire no mutexes
  on the I/O path" or "The read and write paths reuse preallocated scratch
  buffers rather than allocating per operation").
- **Behavior, semantics, errors, and caller obligations:** Describe what the
  program, protocol, format, or API does, how it fails, and what callers must
  guarantee. Do not add `Why ...`, `Design Rationale`, `Why This (and Not X)`,
  `Key wins`, `What is built today`, or defensive `"Unlike X, Y avoids Z"`
  sections. Record real trade-offs and limitations as plain factual sentences
  in the relevant subsection or under `Notes`, `Caveats`, or `Limitations`.
- **No meta-commentary boilerplate:** Omit filler such as "Implementation
  details live in Rustdoc under ..." or "Every flag below was verified against
  `--help`". Reference related manuals in a `See Also` section at the bottom.
- **No marketing or filler words:** Do not use `blazing`, `seamless`,
  `seamlessly`, `cleanly`, `gracefully`, `elegantly`, `simply`, `just` (as a
  minimizer), `easily`, `crucially`, `importantly`, `essentially`,
  `fundamentally`, `first-class`, `ultra-low`, `modern`, `cutting-edge`,
  `battle-tested`, `production-ready`, `robust`, `lightweight`, `delivers`,
  `leverages`, `empowers`, `unlocks`, `streamlines`, `under the hood`,
  `at a glance`, `deep dive`, `out of the box`, or `TL;DR`.
- **Perspective:** Use third person or imperative phrasing (`the calling
  thread`, `the caller`, `the client`, `the server`, `the operator`). Do not
  use first person (`we`, `our`, `let's`, `I`) or second person (`you`,
  `your`) in prose.
- **No contractions:** Write `does not`, `cannot`, `is not`, `it is`,
  `do not`, and `will not`.
- **Spelling and terminology (`man-pages(7)`):**
  - `man page` or `manual page` (not `manpage`)
  - `operating system` (not `OS`)
  - `unprivileged user` (not `non-root` or `non-superuser`)
  - `symbolic link` (not `symlink`)
  - `null byte` (not `NUL` or `zero byte`); `null pointer` or `NULL`
    (not `NULL pointer`)
  - `user space` (noun) and `user-space` (attributive); never `userspace`
  - `command-line`, `run-time`, `32-bit`, `64-bit`, `128-bit` (attributive)
  - Unhyphenated prefixes: `nonblocking`, `nonempty`, `nonzero`,
    `nonnegative`, `nondefault`, `nonportable`, `multithreaded`,
    `multiprocess`, `superblock`, `timestamp`, `lowercase`, `uppercase`
    (keep the hyphen before capitals and acronyms: `non-POSIX`, `non-ASCII`,
    `non-NULL`, `non-PLP`)
- **Latin abbreviations:** Avoid `e.g.`, `i.e.`, `etc.`, and `a.k.a.` in
  running prose. Write `for example`, `that is`, `and so on`, and
  `also known as`. Only short parenthetical asides and compact table cells may
  use `e.g.,` or `i.e.,`, with periods and a trailing comma.
- **Canonical structure (adapted to Markdown):**
  - Topic, daemon, and subsystem manuals (section 7 style): `# <Title>`,
    concise opening paragraph, `## Description` with behavioral subsections,
    optional `## Configuration` or `## Parameters`, `## Failure Modes` or
    `## Errors`, `## Notes` or `## Caveats`, optional `## Examples`, and
    `## See Also`.
  - Format, wire, and storage manuals (section 5 style): opening summary,
    layout or format specification, field definitions, validation and recovery
    rules, limits, and `## See Also`.
  - Command-line references (section 1 and 8 style): `NAME` (lowercase
    description after `-`), `SYNOPSIS`, `DESCRIPTION`, `OPTIONS`,
    `EXIT STATUS`, `ENVIRONMENT`, `FILES`, `NOTES`, `EXAMPLES`, `SEE ALSO`.
  - Client and library manuals (section 3 style): opening summary, execution
    models and operations, errors, thread-safety and caveats, examples, and
    `## See Also`.
- **Single canonical definition:** Define each concept once in its canonical
  manual and link to it elsewhere instead of duplicating tables or summaries.
- **Active specifications only:** Do not retain retired protocol sections in
  active manuals; git history preserves them.
- **Preservation:** Keep cited heading numbers (`N3.`..`N24.`, `R1.`, and
  numbered sections cited by `shinkansen/tests/docs.rs`), opcodes, constants,
  flags, environment variables, defaults, formulas, benchmark numbers, code
  examples, and diagrams intact.

## Diagrams

- Use Mermaid `packet-beta` diagrams for wire and metadata layouts.
- Use ASCII diagrams when Mermaid produces poor layouts.
- Validate Mermaid syntax so GitHub renders every diagram cleanly.

## Gate and Organization Rules

- **ASCII and LF gate:** Keep every manual strictly ASCII with LF line
  endings (no em-dashes, curly quotes, or Unicode arrows or box-drawing
  characters). Run
  `scripts/capped.sh -m 4G -- bazel test --config=integration //shinkansen:docs`
  after any documentation edit or move.
- **Delete superseded manuals:** Remove retired files and update
  `docs/README.md` and citations in the same commit.
- **Directory placement:** Place system and daemon manuals in
  `docs/architecture/`, crate internals in `docs/blocks/`,
  transport/RDMA/AF_XDP/simulator manuals in `docs/network/`,
  reactor and durability manuals in `docs/reactor/`, and
  contributor/client/sizing/performance manuals in `docs/guides/`. Never
  create a catch-all `docs/design/` directory.
- **Sync manuals with code:** Update manuals and doc comments in the same
  commit as KV key renames, default threshold changes, eviction algorithm
  changes, or wire-format changes.
