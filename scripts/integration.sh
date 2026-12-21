#!/bin/bash
# Integration-test / benchmark orchestrator over the veth topology.
#
# Wires the separate processes together in one command: bring up
# the netns+veth pair (scripts/veth-test.sh owns that topology --
# this script calls its subcommands and reads its variables rather
# than duplicating names/addresses), start REAL `snode` servers on
# the host side of the pair, run a named configuration profile
# (scripts/profiles/<name>.sh) with snode-bench inside the
# namespace, record every run as one JSON baseline line, and always
# tear down. Replaces the loopback-only scripts/perf-matrix.sh
# (retired): a veth pair is a real L2 path with settable MTU and
# netem shaping, so numbers mean "network", not "loopback".
#
# Usage:
#   scripts/integration.sh up [--mtu N]   ns+veth up (idempotent), MTU (default 9000)
#   scripts/integration.sh down [dir]     netem off, harness-recorded servers
#                                         TERM->KILL (pid state file), ns+veth gone
#   scripts/integration.sh status         topology, servers, last results dirs
#   scripts/integration.sh list           profiles (name: description) + defaults
#   scripts/integration.sh run <profile> [--repeat N] [--keep] [key=value ...]
#   scripts/integration.sh all  [--repeat N] [--keep] [key=value ...]
#
# up/down/run/all refuse to start while another orchestrator run is
# active (a run lock under ~/scratch/integration/ names the holder);
# --allow-concurrent proceeds with a warning. Servers are killed
# ONLY from the per-invocation pid record ($RESULTS_DIR/pids),
# never by name.
#
# Profiles are sourced bash files; each sets PROFILE_DESC plus any
# of: LANES CLIENTS CHUNKS SIZE INFLIGHT BACKEND(mem|segment)
# FLUSH(delayed|fsync|plp) MTU PUT_ONLY(0|1) GET_ONLY(0|1)
# POPULATE(0|1) READ_STORE(0|1) NETEM NETEM_HOST EXTRA_BENCH QD
# TIMEOUT_MS SERVER_FLAGS REPEAT. Command-line `key=value` overrides
# (lowercase keys) beat the profile:
#   scripts/integration.sh run small-4k backend=mem chunks=2000
#
# Baselines are RECORD-ONLY (no comparison yet): one JSON line per
# run, appended to docs/perf/baselines/<profile>.jsonl (git-tracked,
# append-only). The line is built with python3 json.dumps -- JSON
# is never hand-stringified. Besides the bench's `result` object it
# carries a `device` member: per-server `stats {...}` shutdown
# lines (an OPTIONAL server contract; trees without device counters
# print none) summed across lanes plus derived device GB/s and
# write amplification -- or `null` when no stats line exists.
#
# Env knobs:
#   RESULTS_DIR      run directory (default
#                    ~/scratch/integration/<timestamp>-<pid>; `all`
#                    nests one <profile>-k<k> dir per run). Results
#                    never go to /tmp/kilo (root-owned) nor into the
#                    repo (except the baseline JSONLs).
#   READ_STORE_DIR   persistent read store (default
#                    ~/scratch/integration/read-store): one 25 GiB
#                    lane-<i>.img per lane, created ONCE by a
#                    POPULATE=1 run and then never rewritten or
#                    deleted; READ_STORE=1 runs start their servers
#                    directly on it, WITHOUT formatting.
#   SNODE_BIN / BENCH_BIN / FSCK_BIN  binary overrides (default
#                    $CARGO_TARGET_DIR/release/<name>, built when
#                    missing)
#   CARGO_TARGET_DIR shared build dir (default `<repo>/target`, the
#                    justfile's; on disk, never a tmpfs). A failed
#                    build is reported with its log tail; this script
#                    never deletes anything under it (the dir is
#                    shared with other builds and with `just`).
#   PORT_BASE        first lane UDP port (default 21248 = 0x5300;
#                    lane i uses PORT_BASE+i, each checked free via
#                    ss -lun before start)
#   VETH_MTU         fallback topology MTU (profile/--mtu win)
#   SNODE_PIN / SNODE_PIN_CPUS    thread pinning knobs (echoed in
#                    the context line; consumed by the binaries)
#
# Exit codes: 0 every run PASSed; 1 a run/setup FAILed; 2 usage.
#
# Teardown contract: per-run teardown (netem off, servers
# SIGTERM -> 15 s grace -> SIGKILL) runs in EVERY path through a
# run (happy, bench failure, setup failure) and AGAIN via
# EXIT/INT/TERM traps as a backstop; every teardown step is
# best-effort (|| true) so it can never abort the script. A topology
# this invocation created itself (`run`/`all` on a box with no
# netns yet) is taken down at exit; one the user brought up with
# `up` first is left standing. Teardown is SCOPED to what THIS
# invocation launched: every pid is recorded at launch time (with
# its /proc starttime, so a reused pid can never pass) in
# $RESULTS_DIR/pids and only verified entries from that record are
# ever killed -- there is NO by-name sweep (`pkill -f`), which
# killed concurrent runs' servers twice on 2026-12-19. A port this
# run needs but a foreign process holds is a fast FAIL naming port
# and foreign pid, never a kill. NOTHING of this run is left behind
# (no snode processes, no netem, no morze0, no netns it created). A
# failing setup is a fast `FAIL <profile> setup: <reason>`, never a
# hang.
set -euo pipefail
cd "$(dirname "$0")/.."

export CARGO_TARGET_DIR="${CARGO_TARGET_DIR:-$(cd "$(dirname "$0")/.." && pwd)/target}"
SNODE_BIN="${SNODE_BIN:-$CARGO_TARGET_DIR/release/snode}"
BENCH_BIN="${BENCH_BIN:-$CARGO_TARGET_DIR/release/snode-bench}"
FSCK_BIN="${FSCK_BIN:-$CARGO_TARGET_DIR/release/snode-fsck}"
PORT_BASE="${PORT_BASE:-21248}"
INTEGRATION_ROOT="${INTEGRATION_ROOT:-${XDG_CACHE_HOME:-$HOME/.cache}/morze/integration}"
RESULTS_DIR="${RESULTS_DIR:-$INTEGRATION_ROOT/$(date +%Y%m%d-%H%M%S)-$$}"
READ_STORE_DIR="${READ_STORE_DIR:-$HOME/scratch/integration/read-store}"
SUDO="${SUDO:-sudo -n}"
VETH="scripts/veth-test.sh"
PROF_DIR="scripts/profiles"

# Topology names/addresses: single source of truth is veth-test.sh;
# read them out of its variable assignments instead of repeating.
veth_var() { grep "^$1=" "$VETH" | head -1 | cut -d= -f2-; }

# veth-test.sh is not executable in the tree (mode 644): invoke it
# via bash instead of chmod-ing a file this step only borrows.
veth() { bash "$VETH" "$@"; }
NS=$(veth_var NS)
HOST_IF=$(veth_var HOST_IF)
NS_IF=$(veth_var NS_IF)
HOST_IP=$(veth_var HOST_IP)
NS_IP=$(veth_var NS_IP)

# State the EXIT trap must be able to reach (globals on purpose).
SNODE_PIDS=()    # server pids of the run in flight
SNODE_RCS=()     # their exit statuses, captured by teardown_run
FSCK_RCS=()      # snode-fsck check statuses (segment backend)
RUN_DIR=""       # per-run results directory
TOPO_OWNED=0     # 1 only when run/all CREATED the topology: exit downs it
LAST_RESULT=""   # raw `result {...}` bench line of the run in flight
DEV_JSON="null"  # summed device object (or null)
DEV_LINE=""      # ` | dev write ...` suffix for the PASS/FAIL line
CPU_LOG=""          # per-run CPU sample log ($RUN_DIR/cpu-samples.log)
CPU_SAMPLER_PID=""  # background 100 ms sampler; stopped by stop_cpu_sampler
SRV_CPU_PER_OP="null"   # server CPU us per completed op (or null)
BENCH_CPU_PER_OP="null" # bench CPU us per completed op (or null)
CPU_JSON_PER_OP="null"  # {"srv":..,"bench":..,"srv_busy":..}, one summary_row element
SRV_BUSY_PER_OP="null"  # server stats line's busy per op (REVIEW.md R8)
KEEP=0           # --keep: retain lane images even on PASS
IS_WARMUP=0      # 1 during a discarded warm-up run (memory backend)
RUN_MODE=run
REASONS=""
BENCH_RC=0
BINDS=()
OVERRIDES=()

# Scoped teardown + run-overlap guard (see "Run-overlap guard + pid
# record" below the helpers): PID_FILE records every pid launched;
# LOCK_FILE names the active invocation so runs refuse to overlap.
PID_FILE=""         # "<pid> <proc-starttime>" lines, $RESULTS_DIR/pids
ALLOW_CONCURRENT=0  # --allow-concurrent: override the run lock
LOCK_FILE="$HOME/scratch/integration/.active-run"

usage() {
    cat >&2 <<'EOF'
usage: scripts/integration.sh up [--mtu N]
       scripts/integration.sh down [results-dir]
       scripts/integration.sh status
       scripts/integration.sh list
       scripts/integration.sh run <profile> [--repeat N] [--keep] [key=value ...]
       scripts/integration.sh all  [--repeat N] [--keep] [key=value ...]

up/down/run/all refuse to start while another orchestrator run is
active; pass --allow-concurrent to proceed anyway.
EOF
    exit 2
}

usage_help() {
    cat <<'EOF'
usage: scripts/integration.sh up [--mtu N]   create ns + veth pair (idempotent)
       scripts/integration.sh down [dir]    stop only servers recorded in <dir>/pids
                                            (newest results dir if omitted), netem
                                            off, ns+veth gone. Never by name.
                                            MUST NOT run while another run is in
                                            progress -- the topology is shared.
       scripts/integration.sh status        topology, servers, last results dirs
       scripts/integration.sh list          profiles + current defaults
       scripts/integration.sh run <profile> [--repeat N] [--keep] [key=value ...]
       scripts/integration.sh all  [--repeat N] [--keep] [key=value ...]

up/down/run/all refuse to start while another orchestrator run is
active (lock: ~/scratch/integration/.active-run, naming the holder
run and its results dir); --allow-concurrent proceeds with a
warning -- the runs' measurements WILL interfere.

key=value overrides (lowercase profile variable names) beat the
profile, e.g.: run small-4k backend=mem chunks=2000 repeat=5
EOF
    exit 0
}

die() { echo "integration: $*" >&2; exit 2; }

# -- Run-overlap guard + pid record (scoped teardown) ------------------

# Two concurrent runs share one veth topology, one port base and one
# target/release/snode: overlapping runs destroy each other's
# measurements (and, before teardown was scoped, one run's teardown
# killed the other's servers). up/down/run/all therefore take a lock
# (atomic create) naming the active invocation, and refuse while its
# pid is alive; --allow-concurrent overrides with a loud warning.
# The lock is released by the EXIT trap; a stale lock (holder pid
# dead) is replaced.
acquire_run_lock() {
    mkdir -p "${LOCK_FILE%/*}" 2>/dev/null || true
    local hpid hres hstart ok=0 attempt
    for attempt in 1 2; do
        if (set -o noclobber; printf 'pid=%s\nresults=%s\nstarted=%s\n' \
                "$$" "$RESULTS_DIR" "$(date '+%F %T')" > "$LOCK_FILE") 2>/dev/null; then
            ok=1
            break
        fi
        hpid=$(sed -n 's/^pid=//p' "$LOCK_FILE" 2>/dev/null | head -1) || true
        hres=$(sed -n 's/^results=//p' "$LOCK_FILE" 2>/dev/null | head -1) || true
        hstart=$(sed -n 's/^started=//p' "$LOCK_FILE" 2>/dev/null | head -1) || true
        if [ -n "$hpid" ] && kill -0 "$hpid" 2>/dev/null; then
            if [ "$ALLOW_CONCURRENT" = 1 ]; then
                echo "WARNING: another integration run is active (pid $hpid, results: ${hres:-?}, started ${hstart:-?}); proceeding on --allow-concurrent -- the two runs' measurements WILL interfere"
            else
                {
                    echo "integration: another run is active; refusing to start a second one:"
                    echo "integration:   pid $hpid  results dir: ${hres:-?}  started: ${hstart:-?}"
                    echo "integration: wait for it, or pass --allow-concurrent (measurements will interfere)"
                } >&2
                exit 2
            fi
            ok=1
            break
        fi
        echo "integration: replacing stale run lock (holder pid ${hpid:-?} is not alive)" >&2
        rm -f "$LOCK_FILE"
    done
    [ "$ok" = 1 ] || die "cannot acquire run lock $LOCK_FILE"
}

release_run_lock() {
    # Only ever remove OUR OWN lock (pid match): never another run's.
    [ -f "$LOCK_FILE" ] || return 0
    local hpid
    hpid=$(sed -n 's/^pid=//p' "$LOCK_FILE" 2>/dev/null | head -1) || true
    [ "$hpid" = "$$" ] && rm -f "$LOCK_FILE"
    return 0
}

# Every process this invocation launches is recorded AT LAUNCH TIME
# ("<pid> <proc-starttime>" per line) and teardown kills only
# recorded, verified pids -- never a name, never a pattern. The
# record lives in the results dir so cmd_down can re-read it after
# the fact; every launch site here already has one.
record_pid() {  # $1 = pid, a fresh $! from a background launch
    [ -n "${1:-}" ] || return 0
    if [ -z "$PID_FILE" ]; then
        if [ -n "$RUN_DIR" ]; then
            PID_FILE="$RUN_DIR/pids"
        else
            PID_FILE="$(mktemp "${TMPDIR:-/tmp}/integration-pids.XXXXXX")"
        fi
        : > "$PID_FILE"
    fi
    local st
    st=$(awk '{print $22}' "/proc/$1/stat" 2>/dev/null || true)
    printf '%s %s\n' "$1" "${st:-?}" >> "$PID_FILE"
}

# True only for a process provably started by THIS harness: alive,
# /proc starttime matches the recorded one (a wrapped-around reused
# pid never passes), and argv0 is exactly the recorded binary path.
recorded_pid_alive() {  # $1 pid  $2 starttime -> 0 yes
    [ -n "${1:-}" ] && [ -n "${2:-}" ] || return 1
    kill -0 "$1" 2>/dev/null || return 1
    local st a0
    st=$(awk '{print $22}' "/proc/$1/stat" 2>/dev/null) || return 1
    [ "$st" = "$2" ] || return 1
    a0=""
    read -r -d '' a0 < "/proc/$1/cmdline" 2>/dev/null || true
    [ "$a0" = "$SNODE_BIN" ]
}

# TERM -> 15 s grace -> KILL for recorded pids only. This replaces
# the old `pkill -f "$SNODE_BIN"` backstop entirely: every launch is
# recorded, so by-name matching is redundant AND dangerous (it
# killed concurrent runs' servers, which is what this guards
# against).
kill_recorded() {
    { [ -n "${PID_FILE:-}" ] && [ -f "$PID_FILE" ]; } || return 0
    local p st alive waited
    local -a live=()
    while read -r p st; do
        if recorded_pid_alive "$p" "$st"; then live+=("$p"); fi
    done < "$PID_FILE"
    [ "${#live[@]}" -gt 0 ] || return 0
    for p in "${live[@]}"; do
        kill -TERM "$p" 2>/dev/null || true
    done
    waited=0
    while [ "$waited" -lt 150 ]; do
        alive=0
        for p in "${live[@]}"; do
            if kill -0 "$p" 2>/dev/null; then alive=1; fi
        done
        [ "$alive" -eq 0 ] && break
        sleep 0.1
        waited=$((waited + 1))
    done
    for p in "${live[@]}"; do
        if kill -0 "$p" 2>/dev/null; then
            kill -KILL "$p" 2>/dev/null || true
        fi
    done
    return 0
}

link_mtu() {
    ip -o link show dev "$1" 2>/dev/null \
        | grep -oE 'mtu [0-9]+' | head -1 | cut -d' ' -f2
}

# -- Teardown ----------------------------------------------------------

# Per-run teardown: netem off both sides, servers SIGTERM with a
# 15 s grace then SIGKILL, exit statuses captured for the PASS
# rule. Scoped to THIS invocation: the in-memory pid list of the
# run in flight, then a sweep of the launch-time pid record (both
# verified, never by name). Idempotent (empty pid list = no-op) and
# safe to call from traps: every step is best-effort, nothing
# aborts.
teardown_run() {
    local p alive waited rc
    bash "$VETH" clear >/dev/null 2>&1 || true
    if [ -n "${NETEM_HOST:-}" ]; then
        $SUDO tc qdisc del dev "$HOST_IF" root >/dev/null 2>&1 || true
    fi
    for p in ${SNODE_PIDS[@]:-}; do
        [ -n "$p" ] || continue
        kill -TERM "$p" 2>/dev/null || true
    done
    waited=0
    while [ "$waited" -lt 150 ]; do
        alive=0
        for p in ${SNODE_PIDS[@]:-}; do
            [ -n "$p" ] || continue
            kill -0 "$p" 2>/dev/null && alive=1
        done
        [ "$alive" -eq 0 ] && break
        sleep 0.1
        waited=$((waited + 1))
    done
    for p in ${SNODE_PIDS[@]:-}; do
        [ -n "$p" ] || continue
        if kill -0 "$p" 2>/dev/null; then
            kill -KILL "$p" 2>/dev/null || true
        fi
    done
    SNODE_RCS=()
    for p in ${SNODE_PIDS[@]:-}; do
        [ -n "$p" ] || continue
        rc=0
        wait "$p" 2>/dev/null || rc=$?
        SNODE_RCS+=("$rc")
    done
    SNODE_PIDS=()
    # Scoped backstop: any recorded pid the list above missed (a
    # signal between launch and bookkeeping) -- verified against the
    # pid record, never by name. It can only hold pids THIS
    # invocation launched, so it can never touch another run's
    # servers (that was the old global `pkill -f $SNODE_BIN`).
    kill_recorded
}

on_exit() {
    local rc=$?
    trap - EXIT INT TERM
    set +e
    if [ -n "$CPU_SAMPLER_PID" ]; then
        stop_cpu_sampler   # flag file + wait; never touches servers
    fi
    teardown_run           # in-flight pids first, then the pid record
    release_run_lock
    if [ "$TOPO_OWNED" = 1 ]; then
        bash "$VETH" down >/dev/null 2>&1
    fi
    exit "$rc"
}

# -- Build -------------------------------------------------------------

ensure_binaries() {
    local missing=0 b
    for b in "$SNODE_BIN" "$BENCH_BIN" "$FSCK_BIN"; do
        [ -x "$b" ] || missing=1
    done
    [ "$missing" -eq 0 ] && return 0
    echo "build: cargo build --release (snode, snode-bench, snode-fsck)"
    local log="$RUN_DIR/build.log"
    if ! cargo build --release --manifest-path snode/Cargo.toml \
            --bin snode --bin snode-bench --bin snode-fsck \
            >"$log" 2>&1; then
        if grep -q 'os error 122' "$log"; then
            # A quota or a full filesystem: report and stop (the
            # dir is shared, so nothing under it is ours to delete).
            echo "build: disk quota or space exceeded in $CARGO_TARGET_DIR" >&2
            echo "hint: a full disk, or a per-user quota on that filesystem" >&2
            tail -5 "$log" >&2
            return 1
        else
            tail -5 "$log" >&2
            return 1
        fi
    fi
    for b in "$SNODE_BIN" "$BENCH_BIN" "$FSCK_BIN"; do
        [ -x "$b" ] || { echo "build: $b still missing" >&2; return 1; }
    done
    return 0
}

# -- Device stats (optional server contract) ---------------------------

# The server MAY print one `stats {...}` line on stdout after a
# graceful shutdown (after flush+sync, just before exit 0); trees
# without device counters print none and this must behave exactly
# as before. Parse the LAST line of every server-$i.out, keep it
# only when it starts with `stats ` and parses as JSON, sum the
# counters across lanes and derive device GB/s + write
# amplification from the bench result. Prints two lines: the
# `device` JSON object (or `null`) and the PASS-line suffix
# (possibly empty). This is the only place stats are interpreted.
device_parse() {  # $1 = run dir (server-*.out + bench.out)
    python3 - "$1" <<'PYEOF'
import json, os, sys

run_dir = sys.argv[1]
res = None
try:
    with open(os.path.join(run_dir, "bench.out")) as f:
        for line in f:
            if line.startswith("result "):
                res = json.loads(line.split(" ", 1)[1])
except Exception:
    res = None

stats = []
i = 0
while os.path.exists(os.path.join(run_dir, "server-%d.out" % i)):
    try:
        with open(os.path.join(run_dir, "server-%d.out" % i)) as f:
            lines = [ln.rstrip("\n") for ln in f if ln.strip()]
    except Exception:
        lines = []
    if lines:
        last = lines[-1]
        if last.startswith("stats "):
            try:
                s = json.loads(last.split(" ", 1)[1])
                if isinstance(s, dict):
                    stats.append(s)
            except Exception:
                pass
    i += 1

if not stats:
    print("null")
    print("")
    raise SystemExit

keys = ["puts", "put_bytes", "gets", "get_bytes",
        "dev_writes", "dev_write_bytes",
        "dev_reads", "dev_read_bytes", "dev_syncs",
        "lane_busy_ns", "lane_idle_ns",
        "rounds_with_work", "rounds_idle"]
sums = {}
for k in keys:
    total = 0
    for s in stats:
        v = s.get(k, 0)
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            total += int(v)
    sums[k] = total

wall_ms = res.get("wall_ms", 0) if isinstance(res, dict) else 0
wall_s = wall_ms / 1000.0
payload = 0
if isinstance(res, dict):
    payload = res.get("chunks", 0) * res.get("size", 0)

def gbs(num_bytes):
    # guards: no result line or zero wall -> derived numbers are 0
    return round(num_bytes / wall_s / 1e9, 3) if wall_s > 0 else 0.0

dev = {"backend": stats[0].get("backend", "?")}
dev.update(sums)
dev["dev_write_gbs"] = gbs(sums["dev_write_bytes"])
dev["dev_read_gbs"] = gbs(sums["dev_read_bytes"])
dev["write_amp"] = round(sums["dev_write_bytes"] / payload, 3) \
    if payload > 0 else 0.0

# The lane's busy/idle accounting (REVIEW.md R8), off the servers'
# stats lines. The server computes both per completed operation over
# its own counters (`lane_busy_us_per_op`, `lane_idle_pct`); with
# several servers the record carries the mean. Derived ONLY when
# every server reports them (older binaries' lines lack the fields:
# they stay absent, not zero).
_busy = [s.get("lane_busy_us_per_op") for s in stats]
_idle = [s.get("lane_idle_pct") for s in stats]
_have = lambda xs: bool(xs) and all(
    isinstance(x, (int, float)) and not isinstance(x, bool) for x in xs)
if _have(_busy):
    dev["srv_busy_us_per_op"] = round(sum(_busy) / len(_busy), 3)
if _have(_idle):
    dev["lane_idle_pct"] = round(sum(_idle) / len(_idle), 2)

# The servers' io_uring enter census when they report one (REVIEW.md
# R5): per-site enters split submit-only / wait / submit-and-wait, and
# the CQEs harvested. Carried on the record; printed by the summary.
_io = [s.get("io_enters") for s in stats if isinstance(s.get("io_enters"), dict)]
if _io:
    dev["io_enters"] = _io[0] if len(_io) == 1 else _io

print(json.dumps(dev))
print(" | dev write {:.3f} GB/s ({:.3f}x amp), read {:.3f} GB/s".format(
    dev["dev_write_gbs"], dev["write_amp"], dev["dev_read_gbs"]))
# Third line (the srv_cpu threading pattern): the aggregate
# srv_busy_us_per_op for the baseline line + the cpu summary, null
# when unknown.
print(json.dumps(dev.get("srv_busy_us_per_op")))
PYEOF
}

# -- CPU sampling ------------------------------------------------------

# utime+stime (jiffies) of every snode and snode-bench process,
# sampled every 100 ms for the bench's duration: the sampler loop of
# scripts/sample-cpu.sh, folded in. One "ts pid (comm) utime stime"
# line per process per tick into $RUN_DIR/cpu-samples.log. The
# sampler is an observer: it is NOT wrapped in a memory cap, and it
# is stopped by removing its flag file (never by touching servers).
# NOTE: pgrep -x here sees OTHER runs' snode/snode-bench too, so a
# concurrent run's samples land in this log -- measurement-only
# contamination, deliberately untouched (this change scopes KILLS;
# scoping the sampler needs the bench's real pid, which hides
# behind sudo/ip), and per-pid deltas keep the log parseable.
start_cpu_sampler() {
    CPU_LOG="$RUN_DIR/cpu-samples.log"
    : > "$CPU_LOG"
    local flag="$RUN_DIR/cpu-run.flag"
    : > "$flag"
    (
        while [ -e "$RUN_DIR/cpu-run.flag" ]; do
            ts=$(date +%s.%N)
            for p in $(pgrep -x snode; pgrep -x snode-bench); do
                set -- $(awk '{print $2, $14, $15}' "/proc/$p/stat" 2>/dev/null)
                if [ -n "${2:-}" ]; then
                    echo "$ts $p $1 $2 $3" >> "$CPU_LOG"
                fi
            done
            sleep 0.1
        done
    ) &
    CPU_SAMPLER_PID=$!
}

stop_cpu_sampler() {
    rm -f "$RUN_DIR/cpu-run.flag"
    if [ -n "${CPU_SAMPLER_PID:-}" ]; then
        wait "$CPU_SAMPLER_PID" 2>/dev/null || true
        CPU_SAMPLER_PID=""
    fi
}

# CPU per completed operation (microseconds) from the sample log:
# per-pid (last-first) utime+stime, summed over the server's pids
# and over the bench's, jiffies -> us (SC_CLK_TCK), divided by the
# bench's completed operations (the result line's `succeeded`).
# Prints two JSON values (srv, bench) -- `null` when unknown.
cpu_per_op_parse() {  # $1 = run dir
    python3 - "$1" <<'PYEOF'
import json, os, sys

run_dir = sys.argv[1]
ops = 0
try:
    with open(os.path.join(run_dir, "bench.out")) as f:
        for line in f:
            if line.startswith("result "):
                ops = int(json.loads(
                    line.split(" ", 1)[1]).get("succeeded", 0))
except Exception:
    ops = 0

def per_op(want):
    path = os.path.join(run_dir, "cpu-samples.log")
    if ops <= 0 or not os.path.exists(path):
        return None
    first, last = {}, {}
    with open(path) as f:
        for line in f:
            t = line.split()
            if len(t) != 5 or t[2].strip("()") not in want:
                continue
            try:
                v = int(t[3]) + int(t[4])
            except ValueError:
                continue
            if t[1] not in first:
                first[t[1]] = v
            last[t[1]] = v
    if not first:
        return None
    clk = os.sysconf("SC_CLK_TCK") or 100
    total_us = sum(last[p] - first[p] for p in last) * 1e6 / clk
    return round(total_us / ops, 1)

print(json.dumps(per_op({"snode"})))
print(json.dumps(per_op({"snode-bench"})))
PYEOF
}

# -- Recording ---------------------------------------------------------

# One JSON line per run -> docs/perf/baselines/<profile>.jsonl
# (git-tracked, append-only). Built by python3 json.dumps from the
# bench's result line; never hand-stringified. Best-effort: a
# record failure must not flip a PASSing run.
record_run() {  # $1 profile  $2 run index  $3 pass(0/1)
    # The populate run fills the read store ONCE and is not a
    # measurement: it records no baseline line (PASS or FAIL).
    [ "${POPULATE:-0}" = 1 ] && return 0
    mkdir -p docs/perf/baselines || return 0
    python3 - "$1" "$2" "$3" "$MTU" "$BACKEND" "$FLUSH" \
        "$LANES" "$CLIENTS" "$CHUNKS" "$SIZE" "$INFLIGHT" \
        "$NETEM" "$RUN_DIR" "$DEV_JSON" "$CPU_JSON" "$NETEM_DROPPED" \
        "${SRV_PATH_MTU:-}" "$SRV_CPU_PER_OP" "$BENCH_CPU_PER_OP" \
        "$SRV_BUSY_PER_OP" <<'PYEOF'
import datetime, json, os, subprocess, sys

(profile, k, pass_s, mtu, backend, flush, lanes, clients,
 chunks, size, inflight, netem, run_dir, dev_json, cpu_json,
 netem_dropped, srv_mtu, srv_cpu, bench_cpu, srv_busy) = sys.argv[1:21]

res = None
try:
    with open(os.path.join(run_dir, "bench.out")) as f:
        for line in f:
            if line.startswith("result "):
                res = json.loads(line.split(" ", 1)[1])
except Exception:
    res = None

commit = subprocess.run(["git", "rev-parse", "--short", "HEAD"],
                        capture_output=True, text=True).stdout.strip() \
    or "nogit"
# The baseline files themselves are this harness's output: they must
# not make the code they describe look dirty.
dirty = subprocess.run(
    ["git", "status", "--porcelain", "--untracked-files=no", "--", ".",
     ":(exclude)docs/perf/baselines"],
    capture_output=True, text=True).stdout.strip()
if dirty:
    commit += "-dirty"

# the servers' effective path MTU (the ready line's "mtu", R1 4g):
# recorded alongside the link MTU only when the two can differ
# (SERVER_FLAGS --mtu overriding the link, a hand-raised topology);
# otherwise the "mtu" field above already captures it.
try:
    pm = int(srv_mtu) if srv_mtu else None
except ValueError:
    pm = None

def _num(s):
    try:
        return float(s)
    except ValueError:
        return None

rec = {
    "ts": datetime.datetime.now().astimezone().isoformat(timespec="seconds"),
    "commit": commit,
    "kernel": os.uname().release,
    "load1": float(open("/proc/loadavg").read().split()[0]),
    "mtu": int(mtu),
    "profile": profile,
    "backend": backend,
    # the effective flush label mirrors the server's ready line
    "flush": "mem" if backend == "mem" else flush,
    "lanes": int(lanes),
    "clients": int(clients),
    "chunks": int(chunks),
    "size": int(size),
    "inflight": int(inflight),
    "netem": netem,
    "run": int(k),
    "pass": pass_s == "1",
    "result": res,
    # summed server `stats {...}` lines, or null when absent
    "device": json.loads(dev_json),
    # CPU per completed operation (us), from the 100 ms samples of
    # the run; null when unknown (no samples or no result line)
    "srv_cpu_us_per_op": _num(srv_cpu),
    "bench_cpu_us_per_op": _num(bench_cpu),
    # the stats lines' busy time per completed op (us), the lane's
    # own accounting (REVIEW.md R8); null without server stats
    "srv_busy_us_per_op": _num(srv_busy),
    # the core plan ({"servers": [..], "clients": [..]}), or null
    "cpus": json.loads(cpu_json),
    # packets netem dropped during the run (int), or null without netem
    "netem_dropped": int(netem_dropped) if netem_dropped else None,
    **({"path_mtu": pm} if pm is not None and pm != int(mtu) else {}),
}
out = os.path.join("docs", "perf", "baselines", profile + ".jsonl")
with open(out, "a") as f:
    f.write(json.dumps(rec) + "\n")
print("record: " + out)
PYEOF
}

# -- Profile loading ---------------------------------------------------

load_defaults() {
    LANES=1 CLIENTS=4 CHUNKS=16384 SIZE=65536 INFLIGHT=16
    BACKEND=segment FLUSH=delayed MTU=9000 PUT_ONLY=0
    GET_ONLY=0 POPULATE=0 READ_STORE=0
    NETEM="" NETEM_HOST="" EXTRA_BENCH="" QD=1024
    TIMEOUT_MS=10000 SERVER_FLAGS="" REPEAT=1
    STORE_GIB=""  # fsck format --gib: read-store image size ("" = 25 GiB default)
    PROFILE_DESC="(no description)"
}

# key=value override; keys are the lowercase profile variables.
# Whitelist first (no arbitrary variable names), numeric/enum
# validation second, assignment via printf -v (no eval).
apply_override() {
    local kv="$1" key val var
    key="${kv%%=*}"
    val="${kv#*=}"
    [ "$key" != "$kv" ] || die "override must be key=value: $kv"
    [ -n "$val" ] || die "override needs a value: $kv"
    case "$key" in
        lanes|clients|chunks|size|inflight|qd|timeout_ms|repeat|mtu|put_only|get_only|populate|read_store|read_store_dir|store_gib|backend|flush|netem|netem_host|extra_bench|server_flags) ;;
        *) die "unknown override key: $key" ;;
    esac
    case "$key" in
        lanes|clients|chunks|size|inflight|qd|repeat|store_gib)
            [[ "$val" =~ ^[0-9]+$ ]] && [ "$val" -ge 1 ] \
                || die "$key must be a positive integer"
            ;;
        timeout_ms)
            [[ "$val" =~ ^[0-9]+$ ]] || die "timeout_ms must be an integer >= 0"
            ;;
        mtu)
            [[ "$val" =~ ^[0-9]+$ ]] && [ "$val" -ge 68 ] \
                && [ "$val" -le 65535 ] || die "mtu must be 68..65535"
            ;;
        put_only) case "$val" in 0|1) ;; *) die "put_only must be 0|1" ;; esac ;;
        get_only) case "$val" in 0|1) ;; *) die "get_only must be 0|1" ;; esac ;;
        populate) case "$val" in 0|1) ;; *) die "populate must be 0|1" ;; esac ;;
        read_store) case "$val" in 0|1) ;; *) die "read_store must be 0|1" ;; esac ;;
        backend) case "$val" in mem|segment) ;; *) die "backend must be mem|segment" ;; esac ;;
        flush) case "$val" in delayed|fsync|plp|durable) ;; *) die "flush must be delayed|fsync|plp|durable" ;; esac ;;
    esac
    var="$(printf '%s' "$key" | tr '[:lower:]' '[:upper:]')"
    printf -v "$var" '%s' "$val"
}

# defaults -> profile file -> command-line overrides. Also enforces
# the engine's total-in-flight ceiling (clients x inflight <= 64)
# so a bad profile fails fast instead of stalling mid-run.
load_profile() {  # $1 name  $2 repeat override ("" = none)
    load_defaults
    # shellcheck disable=SC1090
    source "$PROF_DIR/$1.sh"
    local arg
    for arg in "${OVERRIDES[@]}"; do
        [ -n "$arg" ] && apply_override "$arg" || true
    done
    if [ -n "$2" ]; then REPEAT="$2"; fi
    case "$BACKEND" in mem|segment) ;; *) die "profile $1: BACKEND must be mem|segment" ;; esac
    case "$FLUSH" in delayed|fsync|plp|durable) ;; *) die "profile $1: FLUSH must be delayed|fsync|plp|durable" ;; esac
    [ "$LANES" -ge 1 ] && [ "$CLIENTS" -ge 1 ] && [ "$CHUNKS" -ge 1 ] \
        && [ "$SIZE" -ge 1 ] && [ "$INFLIGHT" -ge 1 ] && [ "$QD" -ge 1 ] \
        || die "profile $1: lanes/clients/chunks/size/inflight/qd must be >= 1"
    [ "$TIMEOUT_MS" -ge 0 ] || die "profile $1: TIMEOUT_MS must be >= 0"
    [ "$MTU" -ge 68 ] && [ "$MTU" -le 65535 ] \
        || die "profile $1: MTU $MTU out of range (68..65535)"
    if [ "$((CLIENTS * INFLIGHT))" -gt 64 ]; then
        die "profile $1: clients*inflight=$((CLIENTS * INFLIGHT)) exceeds the 64 total-in-flight engine limit"
    fi
    # The populated store is never rewritten: servers start on it
    # only to read (a put there would write to disk again).
    if [ "$READ_STORE" = 1 ] && [ "$GET_ONLY" != 1 ]; then
        die "profile $1: READ_STORE=1 needs GET_ONLY=1 (the populated store is never rewritten)"
    fi
}

# -- Run context -------------------------------------------------------

# -- Core assignment ---------------------------------------------------
#
# Every process hands out cores from its OWN counter, starting at the
# first core of its set (reactor `pin_next_thread`). With one lane per
# process, left alone every server pins its lane to that same core and
# the bench pins its first worker there too. So the orchestrator gives
# each process an explicit share: one core per server, the next cores
# for the bench's worker threads (it pins them round-robin from its
# set). Ordered pool: the first thread of each physical core (core 0
# stays with the OS), then the hyperthread siblings, core 0's first.
#
#   SERVER_CPUS / CLIENT_CPUS  comma lists fixing that side outright
#   SNODE_PIN_CPUS             the candidate pool, in this order
#   SNODE_PIN=0                no pinning (the children inherit it)
SRV_CPUS=()        # one core per lane
CLIENT_CPUS=""     # comma list: the bench's worker threads
CPU_JSON="null"   # what the baseline line records

# Smallest CPU id sharing a physical core with $1 (ranges like 8-15 ok).
cpu_first_sibling() {
    local list tok min="" a
    list=$(cat "/sys/devices/system/cpu/cpu$1/topology/thread_siblings_list" 2>/dev/null) || list="$1"
    [ -n "$list" ] || list="$1"
    for tok in ${list//,/ }; do
        a=${tok%%-*}
        if [ -z "$min" ] || [ "$a" -lt "$min" ]; then min=$a; fi
    done
    echo "$min"
}

plan_cpus() {  # sets SRV_CPUS[], CLIENT_CPUS, CPU_JSON
    SRV_CPUS=()
    CLIENT_CPUS=""
    CPU_JSON="null"
    [ "${SNODE_PIN:-}" = 0 ] && return 0
    local -a pool=()
    local c
    if [ -n "${SNODE_PIN_CPUS:-}" ]; then
        IFS=, read -r -a pool <<< "$SNODE_PIN_CPUS"
    else
        local -a firsts=() sibs=()
        for c in $(ls -d /sys/devices/system/cpu/cpu[0-9]* 2>/dev/null \
                | sed 's#.*/cpu##' | sort -n); do
            if [ "$(cpu_first_sibling "$c")" = "$c" ]; then
                [ "$c" -eq 0 ] || firsts+=("$c")
            else
                sibs+=("$c")
            fi
        done
        pool=("${firsts[@]:-}" "${sibs[@]:-}")
    fi
    [ "${#pool[@]}" -gt 0 ] || {
        echo "cpus: no core list available; children run unpinned" >&2
        return 0
    }
    local need=$((LANES + CLIENTS)) have=${#pool[@]}
    if [ -z "${SERVER_CPUS:-}" ] && [ "$need" -gt "$have" ]; then
        echo "cpus: $LANES lanes + $CLIENTS clients need $need cores, pool has $have" >&2
        return 1
    fi
    local -a srv=() cli=() pick
    local i off=0
    if [ -n "${SERVER_CPUS:-}" ]; then
        IFS=, read -r -a srv <<< "$SERVER_CPUS"
    else
        for i in $(seq 0 $((LANES - 1))); do srv+=("${pool[$i]}"); done
        off=$LANES
    fi
    if [ -n "${CLIENT_CPUS:-}" ]; then
        IFS=, read -r -a cli <<< "$CLIENT_CPUS"
    else
        for i in $(seq 0 $((CLIENTS - 1))); do cli+=("${pool[$((off + i))]}"); done
    fi
    SRV_CPUS=()
    for i in $(seq 0 $((LANES - 1))); do SRV_CPUS+=("${srv[$((i % ${#srv[@]}))]}"); done
    CLIENT_CPUS=$(IFS=, ; echo "${cli[*]}")
    CPU_JSON=$(printf '{"servers":[%s],"clients":[%s]}' \
        "$(IFS=, ; echo "${SRV_CPUS[*]}")" \
        "$(IFS=, ; echo "${cli[*]}")")
}

# Results are only comparable with box state attached (commit,
# kernel, load, pinning) -- the convention perf-matrix established.
print_context() {
    local commit
    commit=$(git rev-parse --short HEAD 2>/dev/null || echo nogit)
    if [ -n "$(git status --porcelain 2>/dev/null)" ]; then
        commit="$commit-dirty"
    fi
    printf '== context: commit=%s %s load1=%s mtu=%s pin=%s pin_cpus=%s ==\n' \
        "$commit" "$(uname -sr)" \
        "$(awk '{print $1}' /proc/loadavg)" "$MTU" \
        "${SNODE_PIN:-auto}" "${SNODE_PIN_CPUS:-auto}"
}

# -- One run -----------------------------------------------------------

start_servers() {  # fills SNODE_PIDS; 0 ok / 1 setup failed
    SNODE_PIDS=()
    local i port img
    local -a srv_args=()
    for i in $(seq 0 $((LANES - 1))); do
        port=$((PORT_BASE + i))
        if [ "$BACKEND" = segment ]; then
            # The persistent read store: servers start DIRECTLY on
            # $READ_STORE_DIR/lane-<i>.img, never formatted here
            # (its creation is a POPULATE run's whole job; a format
            # here would erase the records read-cold reads).
            if [ "$READ_STORE" = 1 ] || [ "$POPULATE" = 1 ]; then
                img="$READ_STORE_DIR/lane-$i.img"
                srv_args=(--device "$img" --device-flush "$FLUSH")
            else
                img="$RUN_DIR/lane-$i.img"
                if ! "$FSCK_BIN" format "$img" \
                        >"$RUN_DIR/format-$i.log" 2>&1; then
                    echo "fsck format failed for lane $i (see $RUN_DIR/format-$i.log)" >&2
                    return 1
                fi
                srv_args=(--device "$img" --device-flush "$FLUSH")
            fi
        else
            srv_args=(--mem)
        fi
        # The planned core for this lane, or -- with no plan -- no
        # pinning at all (better than every lane on the default first
        # core). SERVER_FLAGS word-splits on purpose.
        local -a launch=(env "SNODE_PIN_CPUS=${SRV_CPUS[$i]:-}")
        [ -n "${SRV_CPUS[$i]:-}" ] || launch=(env SNODE_PIN=0)
        # shellcheck disable=SC2086
        "${launch[@]}" "$SNODE_BIN" "${srv_args[@]}" --port "$port" \
            --bind-ip "$HOST_IP" --qd "$QD" $SERVER_FLAGS \
            >"$RUN_DIR/server-$i.out" 2>"$RUN_DIR/server-$i.err" &
        SNODE_PIDS+=("$!")
        record_pid "$!"   # scoped teardown: kill ONLY what we launched
    done
    return 0
}

# Prove the core plan took effect: each server's lane thread must be
# pinned to exactly the core planned for it (the main thread stays
# unpinned; the lane thread is the one whose mask differs from it).
check_pins() {
    [ "${#SRV_CPUS[@]}" -gt 0 ] || return 0
    local i p t main want got c
    for i in $(seq 0 $((LANES - 1))); do
        p="${SNODE_PIDS[$i]}"
        want="${SRV_CPUS[$i]}"
        main=$(awk '/^Cpus_allowed_list/{print $2}' "/proc/$p/task/$p/status" 2>/dev/null)
        got=""
        for t in "/proc/$p/task"/*; do
            c=$(awk '/^Cpus_allowed_list/{print $2}' "$t/status" 2>/dev/null)
            if [ -n "$c" ] && [ "$c" != "$main" ]; then got=$c; break; fi
        done
        if [ "$got" != "$want" ]; then
            echo "server $i: lane thread pinned to '${got:-?}', planned '$want'" >&2
            return 1
        fi
    done
}

# Poll every server's stdout file for its `ready {` line (50 ms
# cadence); fail fast when a server dies first. Budget: 15 s for
# the usual (fresh-formatted or mem) servers; a server started on
# the persistent read store rebuilds its index over the populated
# records at open (measured ~30 s at 19.7 GB), so 120 s there.
wait_ready() {
    local budget=15
    if [ "$READ_STORE" = 1 ] || [ "$POPULATE" = 1 ]; then
        budget=120
    fi
    local deadline=$((SECONDS + budget)) got i
    while [ "$SECONDS" -lt "$deadline" ]; do
        got=1
        for i in $(seq 0 $((LANES - 1))); do
            grep -q 'ready {' "$RUN_DIR/server-$i.out" 2>/dev/null || got=0
        done
        [ "$got" -eq 1 ] && return 0
        for i in $(seq 0 $((LANES - 1))); do
            if ! kill -0 "${SNODE_PIDS[$i]}" 2>/dev/null; then
                echo "server lane $i exited before ready:" >&2
                tail -3 "$RUN_DIR/server-$i.err" >&2
                return 1
            fi
        done
        sleep 0.05
    done
    echo "ready timeout after ${budget}s" >&2
    return 1
}

parse_binds() {  # fills BINDS[] from the ready lines
    BINDS=()
    local i b
    for i in $(seq 0 $((LANES - 1))); do
        b=$(grep -m1 'ready {' "$RUN_DIR/server-$i.out" 2>/dev/null \
            | python3 -c '
import json, sys
for line in sys.stdin:
    print(json.loads(line.split(" ", 1)[1])["bind"])
    break') || return 1
        [ -n "$b" ] || return 1
        BINDS+=("$b")
    done
    return 0
}

# NETEM goes on the namespace side (morze1 egress), the same place
# veth-test.sh shapes; NETEM_HOST, when a profile defines it,
# shapes host-side egress. qdisc state is recorded for the record.
apply_netem() {
    if [ -n "$NETEM" ]; then
        # shellcheck disable=SC2086  # NETEM is a tc netem arg list
        if ! $SUDO ip netns exec "$NS" tc qdisc replace dev "$NS_IF" \
                root netem $NETEM; then
            return 1
        fi
    fi
    if [ -n "${NETEM_HOST:-}" ]; then
        # shellcheck disable=SC2086
        if ! $SUDO tc qdisc replace dev "$HOST_IF" root netem $NETEM_HOST; then
            return 1
        fi
    fi
    {
        echo "== host $HOST_IF =="
        $SUDO tc -s qdisc show dev "$HOST_IF"
        echo "== ns $NS_IF egress =="
        $SUDO ip netns exec "$NS" tc -s qdisc show dev "$NS_IF"
    } >"$RUN_DIR/qdisc.txt" 2>&1
    return 0
}

run_bench() {  # sets BENCH_RC
    # shellcheck disable=SC2086  # SUDO is a prefix ("sudo -n")
    local server_list extra
    server_list=$(IFS=, ; echo "${BINDS[*]}")
    local -a bench_args=(
        --server "$server_list"
        --clients "$CLIENTS" --chunks "$CHUNKS" --size "$SIZE"
        --inflight "$INFLIGHT" --bind-ip "$NS_IP" --qd "$QD"
        --mtu "$MTU"
        --chunk-timeout-ms "$TIMEOUT_MS"
    )
    [ "$PUT_ONLY" = 1 ] && bench_args+=(--put-only)
    [ "$GET_ONLY" = 1 ] && bench_args+=(--get-only)
    if [ -n "$EXTRA_BENCH" ]; then
        read -r -a extra <<< "$EXTRA_BENCH"
        bench_args+=("${extra[@]}")
    fi
    echo "bench: servers=$server_list chunks=$CHUNKS size=$SIZE clients=$CLIENTS inflight=$INFLIGHT backend=$BACKEND flush=$FLUSH mtu=$MTU netem='${NETEM:-none}'"
    echo "cpus: servers=$(IFS=, ; echo "${SRV_CPUS[*]:-unpinned}") clients=${CLIENT_CPUS:-unpinned}"
    BENCH_RC=0
    # The bench pins its worker threads round-robin from its set; it
    # runs under sudo (which strips the environment), so the variable
    # is set inside the namespace, in front of the binary.
    local pin_env="SNODE_PIN=0"
    [ -n "$CLIENT_CPUS" ] && pin_env="SNODE_PIN_CPUS=$CLIENT_CPUS"
    # shellcheck disable=SC2086
    $SUDO ip netns exec "$NS" env "$pin_env" timeout 300 "$BENCH_BIN" \
        "${bench_args[@]}" \
        >"$RUN_DIR/bench.out" 2>"$RUN_DIR/bench.err" || BENCH_RC=$?
}

fsck_images() {  # fills FSCK_RCS + fsck-$i.txt per lane
    FSCK_RCS=()
    local i rc dir
    # The read store's images live in READ_STORE_DIR (never deleted);
    # ordinary runs' images live in the run dir.
    dir="$RUN_DIR"
    if [ "$READ_STORE" = 1 ] || [ "$POPULATE" = 1 ]; then
        dir="$READ_STORE_DIR"
    fi
    for i in $(seq 0 $((LANES - 1))); do
        rc=0
        "$FSCK_BIN" check "$dir/lane-$i.img" \
            >"$RUN_DIR/fsck-$i.txt" 2>&1 || rc=$?
        FSCK_RCS+=("$rc")
    done
}

# -- Read store (persistent, populated once) ---------------------------

# Summed `records: N ok` across the read store's lane images (or
# nothing when any image is missing or unreadable). The expected
# count is CHUNKS in total: the bench hashes chunk ids 0..CHUNKS-1
# across lanes, so the per-lane split is hash-dependent but the sum
# is not.
read_store_records() {  # $1 = store dir; echoes the count
    local dir="$1" i n out=0
    for i in $(seq 0 $((LANES - 1))); do
        [ -f "$dir/lane-$i.img" ] || return 1
        n=$("$FSCK_BIN" check "$dir/lane-$i.img" 2>/dev/null \
            | sed -n 's/^records: *\([0-9]*\) ok.*/\1/p') || return 1
        [ -n "$n" ] || return 1
        out=$((out + n))
    done
    echo "$out"
}

# POPULATE pre-flight: format every lane image that is absent (a
# store is created exactly once), refuse anything in between, and
# short-circuit the whole run when the store already holds the
# expected record count. Prints the skip line and returns 2 for
# "already populated", 0 when ready to populate, 1 on setup failure.
populate_prepare() {  # $1 profile  $2 k
    local profile="$1" k="$2" i have="" missing=0 recs
    mkdir -p "$READ_STORE_DIR" || return 1
    for i in $(seq 0 $((LANES - 1))); do
        if [ -f "$READ_STORE_DIR/lane-$i.img" ]; then
            have="$have $i"
        else
            missing=1
        fi
    done
    if [ "$missing" = 0 ]; then
        recs=$(read_store_records "$READ_STORE_DIR") || recs=""
        if [ -n "$recs" ] && [ "$recs" -eq "$CHUNKS" ]; then
            echo "read store already populated: $READ_STORE_DIR holds $recs records -- skipping the run (delete $READ_STORE_DIR to re-populate)"
            return 2
        fi
        echo "setup: $READ_STORE_DIR exists but holds ${recs:-unreadable} records, expected $CHUNKS" >&2
        echo "setup: the read store is never rewritten -- delete it and re-populate" >&2
        return 1
    fi
    if [ -n "$have" ]; then
        echo "setup: partial read store (lane image(s)$have present, others missing)" >&2
        echo "setup: delete $READ_STORE_DIR and re-populate from scratch" >&2
        return 1
    fi
    local -a fmt_args=()
    # STORE_GIB sizes the image (fsck format --gib); empty keeps the
    # fsck default geometry (25 GiB), so nothing else changes. Open
    # reads the real geometry from the superblock either way.
    [ -n "$STORE_GIB" ] && fmt_args=(--gib "$STORE_GIB")
    for i in $(seq 0 $((LANES - 1))); do
        if ! "$FSCK_BIN" format "$READ_STORE_DIR/lane-$i.img" "${fmt_args[@]}" \
                >"$RUN_DIR/format-$i.log" 2>&1; then
            echo "setup: fsck format failed for $READ_STORE_DIR/lane-$i.img (see $RUN_DIR/format-$i.log)" >&2
            return 1
        fi
    done
    echo "populate: formatted $LANES image(s) (${STORE_GIB:-25} GiB each) in $READ_STORE_DIR"
    return 0
}

# READ_STORE pre-flight: every lane image must exist -- the servers
# start on it WITHOUT formatting, and a format here would erase the
# records. A missing store is a clear message, not a re-populate.
read_store_check() {
    local i
    for i in $(seq 0 $((LANES - 1))); do
        if [ ! -f "$READ_STORE_DIR/lane-$i.img" ]; then
            echo "setup: read store image $READ_STORE_DIR/lane-$i.img missing" >&2
            echo "setup: run \`just integration run read-populate\` once" >&2
            return 1
        fi
    done
}

# Invariant check of the bench result object; prints one reason
# token per violated invariant (empty output = clean).
check_result_json() {
    python3 - "$RUN_DIR/bench.out" "$CHUNKS" "$LANES" <<'PYEOF'
import json, sys

out, chunks, lanes = sys.argv[1], int(sys.argv[2]), int(sys.argv[3])
res = None
try:
    with open(out) as f:
        for line in f:
            if line.startswith("result "):
                res = json.loads(line.split(" ", 1)[1])
except Exception as e:
    print("result-unparseable(%s)!" % e)
    raise SystemExit
if res is None:
    print("no-result-line!")
    raise SystemExit
if res.get("succeeded") != chunks:
    print("succeeded=%s!=%s!" % (res.get("succeeded"), chunks))
if res.get("failed") != 0:
    print("failed=%s!" % res.get("failed"))
if res.get("refusals") != 0:
    print("refusals=%s!" % res.get("refusals"))
if res.get("servers") != lanes:
    print("servers=%s!=%s!" % (res.get("servers"), lanes))
PYEOF
}

# The full PASS rule -> REASONS (empty = PASS): bench exit 0;
# succeeded == chunks, failed == 0, refusals == 0, servers ==
# LANES; every server exit 0 with `stopped` on stderr; segment
# backend: every fsck report clean (`problems:       none`) + exit 0.
evaluate_run() {  # $1 = bench exit code
    local bench_rc="$1" i rc jr
    REASONS=""
    if [ "$bench_rc" -ne 0 ]; then REASONS="bench-exit=$bench_rc!"; fi
    jr=$(check_result_json | tr '\n' ' ' || true)
    [ -n "$jr" ] && REASONS+=" $jr"
    for i in $(seq 0 $((LANES - 1))); do
        rc="${SNODE_RCS[$i]:-?}"
        [ "$rc" = 0 ] || REASONS+=" server-$i-exit=$rc!"
        grep -q 'stopped' "$RUN_DIR/server-$i.err" 2>/dev/null \
            || REASONS+=" server-$i-no-stopped!"
        if [ "$BACKEND" = segment ]; then
            [ "${FSCK_RCS[$i]:-1}" = 0 ] || REASONS+=" fsck-$i-exit=${FSCK_RCS[$i]:-?}!"
            grep -q 'problems:       none' "$RUN_DIR/fsck-$i.txt" 2>/dev/null \
                || REASONS+=" fsck-$i-dirty!"
        fi
    done
}

# The numbers after PASS, perf-matrix style.
pass_summary() {
    python3 - "$RUN_DIR/bench.out" <<'PYEOF'
import json, sys

res = None
try:
    with open(sys.argv[1]) as f:
        for line in f:
            if line.startswith("result "):
                res = json.loads(line.split(" ", 1)[1])
except Exception:
    res = None
if not isinstance(res, dict):
    print("(no result line)")
    raise SystemExit
print("{:.1f} ops/s, {:.3f} GB/s, wall {:.0f} ms".format(
    res["ops_per_sec"], res["gb_per_sec"], res["wall_ms"]))
PYEOF
}

fail_run() {  # $1 profile  $2 k  $3 reason (teardown already done)
    printf 'FAIL %-18s run%s [%s]\n' "$1" "$2" "$3"
    record_run "$1" "$2" 0 || true
}

run_once() {  # $1 profile  $2 k  $3 n -> 0 PASS / 1 FAIL
    local profile="$1" k="$2" n="$3" i port
    RUN_DIR="$RESULTS_DIR"
    [ "$RUN_MODE" = all ] && RUN_DIR="$RESULTS_DIR/$profile-k$k"
    mkdir -p "$RUN_DIR"
    SNODE_PIDS=()
    SNODE_RCS=()
    FSCK_RCS=()
    LAST_RESULT=""
    DEV_JSON="null"
    DEV_LINE=""
    NETEM_DROPPED=""
    CPU_LOG=""
    CPU_SAMPLER_PID=""
    SRV_CPU_PER_OP="null"
    BENCH_CPU_PER_OP="null"
    CPU_JSON_PER_OP="null"
    echo "-- $profile run $k/$n --"

    ensure_binaries \
        || { fail_run "$profile" "$k" "setup: build failed (log: $RUN_DIR/build.log)"; return 1; }

    # The persistent read store, before any topology comes up (the
    # populate skip must not even create the netns): POPULATE formats
    # images that are absent and skips when the store already holds
    # the expected record count; READ_STORE only proves it exists.
    if [ "$POPULATE" = 1 ]; then
        local prep_rc=0
        populate_prepare "$profile" "$k" || prep_rc=$?
        if [ "$prep_rc" = 2 ]; then
            return 0
        elif [ "$prep_rc" != 0 ]; then
            fail_run "$profile" "$k" "setup: read store prepare failed (see above)"
            return 1
        fi
    elif [ "$READ_STORE" = 1 ]; then
        if ! read_store_check; then
            fail_run "$profile" "$k" "setup: read store missing -- run read-populate once"
            return 1
        fi
    fi

    # Topology + per-run MTU: veth-test.sh owns names/addresses;
    # VETH_MTU feeds `up` so the right MTU lands in one step; the
    # link check catches a stale pre-existing topology.
    # Own the topology only if this run CREATED it: a topology the
    # user brought up themselves (`up`, to iterate by hand) outlives
    # run/all and is left exactly as it was (MTU changes included).
    # `ip netns list` prints "<name> (id: N)" once a process has run
    # inside, hence the first-field match.
    if ! $SUDO ip netns list 2>/dev/null \
            | awk '{print $1}' | grep -qx "$(veth_var NS)"; then
        TOPO_OWNED=1
    fi
    if ! VETH_MTU="$MTU" bash "$VETH" up >/dev/null 2>&1; then
        fail_run "$profile" "$k" "setup: topology up failed (passwordless sudo?)"
        return 1
    fi
    local cur_mtu
    cur_mtu=$(link_mtu "$HOST_IF" || true)
    if [ "$cur_mtu" != "$MTU" ]; then
        if ! bash "$VETH" mtu "$MTU" >/dev/null 2>&1; then
            fail_run "$profile" "$k" "setup: mtu $MTU apply failed"
            return 1
        fi
    fi

    # Ports must be free BEFORE anything starts: a leftover server
    # on a lane port would silently answer the bench. A busy port
    # is a FAST FAIL naming the holder (ss -lunp; pids need sudo) --
    # usually another run's server or a crashed driver's leftover.
    # This run NEVER kills it: clear it by hand, scoped to your own
    # pids.
    local busy="" port_owner
    for i in $(seq 0 $((LANES - 1))); do
        port=$((PORT_BASE + i))
        if ss -lun 2>/dev/null | grep -qE ":${port}([[:space:]]|$)"; then
            port_owner=$($SUDO ss -lunp 2>/dev/null \
                | grep -E ":${port}([[:space:]]|$)" \
                | grep -oE 'pid=[0-9]+' | head -1 | cut -d= -f2) || true
            if [ -n "$port_owner" ]; then
                busy="$busy $port (pid $port_owner)"
            else
                busy="$busy $port (holder pid not shown)"
            fi
        fi
    done
    if [ -n "$busy" ]; then
        fail_run "$profile" "$k" \
            "setup: udp port(s)$busy busy -- foreign holder, this run never kills it"
        return 1
    fi

    if ! plan_cpus; then
        fail_run "$profile" "$k" "setup: not enough cores for $LANES lanes + $CLIENTS clients"
        return 1
    fi

    if ! start_servers; then
        teardown_run
        fail_run "$profile" "$k" "setup: servers failed to start (see $RUN_DIR/server-*.err)"
        return 1
    fi
    if ! wait_ready; then
        teardown_run
        fail_run "$profile" "$k" "setup: servers not ready in 15s (see $RUN_DIR/server-*.err)"
        return 1
    fi
    if ! check_pins; then
        teardown_run
        fail_run "$profile" "$k" "setup: a server is not on its planned core"
        return 1
    fi
    if ! parse_binds; then
        teardown_run
        fail_run "$profile" "$k" "setup: cannot parse ready bind addresses"
        return 1
    fi
    if ! apply_netem; then
        teardown_run
        fail_run "$profile" "$k" "setup: netem apply failed"
        return 1
    fi

    start_cpu_sampler
    run_bench
    stop_cpu_sampler
    # CPU per completed op from the samples (null when unknown)
    local cpuv
    cpuv=$(cpu_per_op_parse "$RUN_DIR" || true)
    SRV_CPU_PER_OP="null"
    BENCH_CPU_PER_OP="null"
    CPU_JSON_PER_OP="null"
    if [ -n "$cpuv" ]; then
        { read -r SRV_CPU_PER_OP; read -r BENCH_CPU_PER_OP; } <<< "$cpuv" || true
        CPU_JSON_PER_OP=$(printf '{"srv":%s,"bench":%s}' \
            "$SRV_CPU_PER_OP" "$BENCH_CPU_PER_OP")
    fi
    # Netem's own accounting AFTER the run (its drop count), so a
    # shaped/lossy baseline carries the loss it actually measured.
    NETEM_DROPPED=""
    if [ -n "$NETEM" ]; then
        $SUDO ip netns exec "$NS" tc -s qdisc show dev "$NS_IF" \
            >"$RUN_DIR/qdisc-after.txt" 2>&1 || true
        NETEM_DROPPED=$(sed -n 's/.*dropped \([0-9]*\),.*/\1/p' \
            "$RUN_DIR/qdisc-after.txt" 2>/dev/null | head -1)
    fi
    teardown_run
    if [ "$BACKEND" = segment ]; then
        fsck_images
    fi

    # Optional server stats (graceful-shutdown lines); absent in
    # trees without device counters -- behaves exactly as before.
    local devout
    devout=$(device_parse "$RUN_DIR" || true)
    if [ -n "$devout" ]; then
        { read -r DEV_JSON; read -r DEV_LINE; read -r SRV_BUSY_PER_OP; } <<< "$devout" || true
        # No stats lines: the third read comes back empty.
        [ -n "$SRV_BUSY_PER_OP" ] || SRV_BUSY_PER_OP="null"
        # The cpu summary row gains the stats line's busy per op
        # next to srv_us_per_op (threaded like srv_cpu itself).
        CPU_JSON_PER_OP=$(printf '{"srv":%s,"bench":%s,"srv_busy":%s}' \
            "$SRV_CPU_PER_OP" "$BENCH_CPU_PER_OP" "$SRV_BUSY_PER_OP")
    fi

    LAST_RESULT=$(grep '^result ' "$RUN_DIR/bench.out" 2>/dev/null | tail -1) || true

    evaluate_run "$BENCH_RC"
    if [ "$IS_WARMUP" = 1 ]; then
        if [ -z "$REASONS" ]; then
            printf 'WARMUP %-16s (memory backend, discarded)\n' "$profile"
        else
            local wreasons
            wreasons=$(printf '%s' "$REASONS" | tr '\n' ' ' | tr -s ' ' | sed 's/^ //; s/ $//')
            printf 'WARMUP %-16s (discarded; [%s])\n' "$profile" "$wreasons"
        fi
        return 0
    fi
    if [ -z "$REASONS" ]; then
        local pl cl=""
        pl=$(pass_summary || true)
        [ "$SRV_CPU_PER_OP" != "null" ] && cl+=" | cpu srv=${SRV_CPU_PER_OP}us/op"
        [ "$BENCH_CPU_PER_OP" != "null" ] && cl+=" bench=${BENCH_CPU_PER_OP}us/op"
        printf 'PASS %-18s run%s %s%s%s\n' "$profile" "$k" "$pl" "$DEV_LINE" "$cl"
        record_run "$profile" "$k" 1 || true
        # Lane images are reproducible and the largest artifact:
        # drop them after a clean fsck unless --keep. Logs stay.
        # The persistent read store's images live in READ_STORE_DIR,
        # not here, so this never touches them (a populated store is
        # never rewritten OR deleted by a run).
        if [ "$KEEP" != 1 ] && [ "$BACKEND" = segment ]; then
            rm -f "$RUN_DIR"/lane-*.img || true
        fi
        return 0
    fi
    local reasons
    reasons=$(printf '%s' "$REASONS" | tr '\n' ' ' | tr -s ' ' | sed 's/^ //; s/ $//')
    printf 'FAIL %-18s run%s [%s]%s\n' "$profile" "$k" "$reasons" "$DEV_LINE"
    record_run "$profile" "$k" 0 || true
    return 1
}

# -- Repeat summary ----------------------------------------------------

# Median/min/max row over the repeats. Perf columns always; device
# columns print `-` unless at least one run carried server stats
# (the optional contract) -- medians then cover the runs that do.
summary_row() {  # args: result lines... "--" device jsons...
    python3 - "$@" <<'PYEOF'
import json, statistics, sys

args = sys.argv[1:]
seps = [i for i, a in enumerate(args) if a == "--"]
sep = seps[0] if seps else len(args)
sep2 = seps[1] if len(seps) > 1 else len(args)
rows = []
for a in args[:sep]:
    if a.startswith("result "):
        try:
            rows.append(json.loads(a.split(" ", 1)[1]))
        except Exception:
            pass
devs = []
for a in args[sep + 1:sep2]:
    d = None
    if a and a != "null":
        try:
            d = json.loads(a)
            if not isinstance(d, dict):
                d = None
        except Exception:
            d = None
    devs.append(d)

cpurows = []
for a in args[sep2 + 1:]:
    if not a or a == "null":
        continue
    try:
        d = json.loads(a)
        if isinstance(d, dict):
            cpurows.append(d)
    except Exception:
        pass

def triple(getter):
    vals = [getter(r) for r in rows]
    if not vals:
        return "n/a"
    return "med={:.3f} [min={:.3f}, max={:.3f}]".format(
        statistics.median(vals), min(vals), max(vals))

def dtriple(key):
    vals = [d[key] for d in devs if d]
    if not vals:
        return "-"
    return "med={:.3f} [min={:.3f}, max={:.3f}] (n={}/{})".format(
        statistics.median(vals), min(vals), max(vals), len(vals), len(devs))

def ctriple(key):
    vals = [d[key] for d in cpurows
            if key in d and d[key] is not None]
    if not vals:
        return "-"
    return "med={:.1f} [min={:.1f}, max={:.1f}] us/op (n={}/{})".format(
        statistics.median(vals), min(vals), max(vals), len(vals), len(cpurows))

perf = ("ops/s " + triple(lambda r: r["ops_per_sec"])
        + " | put_p99_ms " + triple(lambda r: r["put_ms"]["p99"])
        + " | get_p99_ms " + triple(lambda r: r["get_ms"]["p99"])
        + " | wall_ms " + triple(lambda r: r["wall_ms"]))
print("summary: " + perf)
print("summary: dev " + " | ".join(
    key + " " + dtriple(key)
    for key in ["dev_write_gbs", "dev_read_gbs", "write_amp"]))
print("summary: cpu srv_us_per_op " + ctriple("srv")
      + " | srv_busy_us_per_op " + ctriple("srv_busy")
      + " | bench_us_per_op " + ctriple("bench"))
_io = [d.get("io_enters") for d in devs if d and d.get("io_enters")]
if _io:
    print("summary: io_enters " + json.dumps(
        _io[0] if len(_io) == 1 else _io, separators=(",", ":")))
PYEOF
}

# -- Subcommands -------------------------------------------------------

cmd_up() {
    acquire_run_lock   # an MTU change mid-run disturbs a measurement
    local mtu_req=""
    while [ $# -gt 0 ]; do
        case "$1" in
            --mtu)
                [ $# -ge 2 ] || die "up: --mtu needs a number"
                mtu_req="$2"
                shift 2
                ;;
            *) die "up: unknown option: $1" ;;
        esac
    done
    if [ -n "$mtu_req" ]; then
        # veth-test.sh reads VETH_MTU itself: one source of the default
        VETH_MTU="$mtu_req" bash "$VETH" up
    else
        bash "$VETH" up
    fi
}

cmd_down() {  # [results-dir]  (--allow-concurrent is handled at dispatch)
    # Scoped: kills ONLY servers the harness recorded (pid state
    # file <dir>/pids, verified pid + /proc starttime + argv0) and
    # prints them first; with no state file it kills NOTHING (the
    # old by-name `pkill -f "$SNODE_BIN"` killed concurrent runs'
    # servers). Then clears netem and takes the topology down.
    # MUST NOT be run while another run is in progress: the
    # topology is shared -- the run lock refuses that; never bypass
    # it for a `down`.
    acquire_run_lock
    set +e
    local dir state p st
    dir="${1:-}"
    if [ -z "$dir" ]; then
        # Newest pid record wins: results dirs are timestamped, so
        # the last harness invocation is found without naming it.
        # shellcheck disable=SC2012  # results dirs, not sources
        dir=$(ls -1dt "$INTEGRATION_ROOT/"*/pids "$HOME/scratch/integration/"*/pids 2>/dev/null | head -1)
        dir="${dir%/pids}"
    fi
    state="${dir:+$dir/pids}"
    if [ -n "$state" ] && [ -f "$state" ]; then
        echo "down: servers recorded in $state:"
        while read -r p st; do
            if recorded_pid_alive "$p" "$st"; then
                printf '  pid %s  %s\n' "$p" \
                    "$(tr '\0' ' ' < "/proc/$p/cmdline" 2>/dev/null)"
            fi
        done < "$state"
        PID_FILE="$state"
        kill_recorded
    else
        echo "down: no pid state file (${state:-none}) -- killing nothing, never by name"
    fi
    bash "$VETH" clear >/dev/null 2>&1
    $SUDO tc qdisc del dev "$HOST_IF" root >/dev/null 2>&1
    bash "$VETH" down
}

cmd_status() {
    echo "== topology =="
    if ip netns list 2>/dev/null | grep -qw "$NS"; then
        echo "netns $NS: present"
        echo "$HOST_IF: $(ip -o link show dev "$HOST_IF" 2>/dev/null | grep -oE 'mtu [0-9]+' || echo absent)"
        echo "netem ($NS_IF egress): $($SUDO ip netns exec "$NS" tc qdisc show dev "$NS_IF" 2>/dev/null | grep -o 'netem .*' || echo none)"
    else
        echo "netns $NS: absent"
    fi
    echo "== servers =="
    # Informational, never a kill list: any snode on the box shows
    # here, including servers of ANOTHER active run. Nothing in this
    # script kills by name; teardown only ever touches its own pid
    # record (see record_pid / kill_recorded).
    pgrep -x -a snode || echo "none"
    echo "== results =="
    ls -1dt "$INTEGRATION_ROOT/"* 2>/dev/null | head -3 || echo "none"
}

cmd_list() {
    local f name desc
    echo "profiles in $PROF_DIR:"
    for f in "$PROF_DIR"/*.sh; do
        [ -e "$f" ] || continue
        name=$(basename "$f" .sh)
        # source in a subshell: profiles only set variables
        desc=$(source "$f" >/dev/null 2>&1; printf '%s' "${PROFILE_DESC:-?}")
        printf '  %-16s %s\n' "$name" "$desc"
    done
    echo "defaults (when a profile does not set them):"
    echo "  LANES=1 CLIENTS=4 CHUNKS=16384 SIZE=65536 INFLIGHT=16 BACKEND=segment"
    echo "  FLUSH=delayed MTU=9000 PUT_ONLY=0 GET_ONLY=0 POPULATE=0 READ_STORE=0"
    echo "  NETEM= QD=1024 TIMEOUT_MS=10000 REPEAT=1"
    echo "  READ_STORE_DIR=$READ_STORE_DIR"
}

cmd_runs() {  # $1 = run|all, rest = flags + overrides
    RUN_MODE="$1"
    local mode="$1"
    shift
    local profile="" repeat_cli="" arg
    local -a overrides=()
    while [ $# -gt 0 ]; do
        arg="$1"
        case "$arg" in
            --repeat)
                [ $# -ge 2 ] || die "$mode: --repeat needs a number"
                repeat_cli="$2"
                [[ "$repeat_cli" =~ ^[0-9]+$ ]] || die "--repeat must be a number"
                shift 2
                ;;
            --keep) KEEP=1; shift ;;
            *=*) overrides+=("$arg"); shift ;;
            -h|--help) usage_help ;;
            *)
                if [ "$mode" = run ] && [ -z "$profile" ]; then
                    profile="$arg"
                else
                    die "$mode: unexpected argument: $arg"
                fi
                shift
                ;;
        esac
    done
    OVERRIDES=("${overrides[@]:-}")

    if [ "$mode" = run ]; then
        [ -n "$profile" ] || die "run: profile name required (see list)"
        [[ "$profile" =~ ^[A-Za-z0-9._-]+$ ]] || die "bad profile name: $profile"
        [ -f "$PROF_DIR/$profile.sh" ] || die "no such profile: $profile (see list)"
    fi

    acquire_run_lock
    mkdir -p "$RESULTS_DIR"
    PID_FILE="$RESULTS_DIR/pids"   # launch-time record for scoped teardown
    : > "$PID_FILE"
    load_defaults
    for arg in "${OVERRIDES[@]}"; do
        [ -n "$arg" ] && apply_override "$arg" || true
    done
    print_context
    $SUDO true 2>/dev/null || {
        echo "FAIL sudo: passwordless sudo unavailable -- the topology needs it" >&2
        exit 1
    }

    local anyfail=0 p k n passcnt prof_fail
    local -a profiles=() reslines=() devlines=() cpulines=() failed_profiles=()
    if [ "$mode" = run ]; then
        profiles=("$profile")
    else
        for p in "$PROF_DIR"/*.sh; do
            [ -e "$p" ] || continue
            profiles+=("$(basename "$p" .sh)")
        done
        [ "${#profiles[@]}" -gt 0 ] || die "no profiles in $PROF_DIR"
    fi

    for p in "${profiles[@]}"; do
        load_profile "$p" "$repeat_cli"
        n="$REPEAT"
        [ "$n" -ge 1 ] || n=1
        passcnt=0
        prof_fail=0
        reslines=()
        devlines=()
        cpulines=()
        echo "== profile $p: $PROFILE_DESC =="
        # R18: discard one warm-up run on the memory backend (first run
        # pays page faults that distort throughput).
        if [ "$BACKEND" = mem ]; then
            LAST_RESULT=""
            DEV_JSON="null"
            DEV_LINE=""
            NETEM_DROPPED=""
            IS_WARMUP=1
            run_once "$p" 0 "$n" || true
            IS_WARMUP=0
        fi
        for k in $(seq 1 "$n"); do
            LAST_RESULT=""
            DEV_JSON="null"
            DEV_LINE=""
            NETEM_DROPPED=""
            if run_once "$p" "$k" "$n"; then
                passcnt=$((passcnt + 1))
            else
                anyfail=1
                prof_fail=1
            fi
            reslines+=("$LAST_RESULT")
            devlines+=("$DEV_JSON")
            cpulines+=("$CPU_JSON_PER_OP")
        done
        if [ "$prof_fail" -ne 0 ]; then
            failed_profiles+=("$p")
        fi
        printf '== summary %s: %s/%s pass ==\n' "$p" "$passcnt" "$n"
        summary_row "${reslines[@]}" "--" "${devlines[@]}" "--" "${cpulines[@]}"
    done
    if [ "$anyfail" -ne 0 ]; then
        printf 'FAIL %s: %s/%s profile(s) failed (%s)\n' \
            "$mode" "${#failed_profiles[@]}" "${#profiles[@]}" "${failed_profiles[*]}"
    fi
    return "$anyfail"
}

# -- Traps (installed last: nothing above spawns servers) --------------

trap on_exit EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

# --allow-concurrent is accepted on every subcommand: strip it here
# (the guard inside up/down/run/all consumes it).
_dispatch_args=()
for _arg in "$@"; do
    if [ "$_arg" = "--allow-concurrent" ]; then
        ALLOW_CONCURRENT=1
    else
        _dispatch_args+=("$_arg")
    fi
done
set -- "${_dispatch_args[@]}"

case "${1:-}" in
    up) shift; cmd_up "$@" ;;
    down) shift; cmd_down "$@" ;;
    status) cmd_status ;;
    list) cmd_list ;;
    # debug helper: device stats parsing against a run/simulation dir
    _device-parse)
        [ -n "${2:-}" ] || die "_device-parse needs a run dir"
        device_parse "$2"
        ;;
    run|all) cmd_runs "$1" "${@:2}" ;;
    -h|--help) usage_help ;;
    *) usage ;;
esac
