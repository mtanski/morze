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

## Paths
Use paths relative to the repository root (or the session
workdir) in shell commands. Windows-style paths (`C:\...`) and
PowerShell cmdlets are wrong here -- the shell is bash on WSL2.
Cargo builds share one target dir on disk, `<repo>/target` (see
`justfile` for the default; override `CARGO_TARGET_DIR` freely; do not
put it on a tmpfs).

## edit tool discipline
- Re-`read` the target region in the same turn immediately before each `edit`.
- Keep `oldString` short (≤ 5 lines) and unique; include surrounding context only as
  needed to disambiguate.
- Never reconstruct `oldString` from memory or from a summary — copy it exactly from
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
