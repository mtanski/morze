#!/bin/bash
# capped.sh -- run a command in its own cgroup under a hard memory limit.
#
# The limit is a cgroup property, so the OOM killer stays INSIDE the
# group: a runaway process is killed there and nothing outside it
# (this shell, the editor, the session) is touched. Without this, a
# test binary that grew to 23 GiB took the whole session down
# (2026-12-16; REVIEW.md R18). Every test, benchmark and server run
# goes through this script.
#
# usage: scripts/capped.sh [-m <limit>] [-n <name>] [--] <command> [args...]
#   -m <limit>  the memory limit (cgroup syntax: 512M, 2G, ...).
#               Default $CAPPED_MEM or 2G.
#   -n <name>   a name for the unit (shown by systemd-cgls and in the
#               kernel log). Default capped-<pid>.
#
# What the unit gets:
#   MemoryMax=<limit>       the hard limit; MemorySwapMax=0: no swap
#                           (swapping would only hide the leak);
#   memory.oom.group=1       set by the command on its own cgroup at
#                           start: if ANY process in the group is
#                           OOM-killed, all of them are, so a
#                           `cargo test` whose child balloons does
#                           not leave the rest running. (This systemd
#                           has no `MemoryOOMGroup=` property; the
#                           kernel knob is, and the user's scopes are
#                           delegated, so the command can set it.);
#   OOMPolicy=kill          the group is torn down, not left paused.
# The network namespace is the caller's business (the integration
# harness uses `ip netns exec` inside the capped command).
#
# Exit status: the command's own. 137 means the limit killed it;
# the script says so on stderr and exits 137.
#
# If no user systemd session is available (no cgroup delegation), the
# script REFUSES to run uncapped unless CAPPED_ALLOW_UNCAPPED=1 is set:
# a silent fallback to "no limit" is the failure this script exists
# to prevent.
set -u

usage() {
    sed -n '2,30p' "$0" | sed 's/^# \{0,1\}//' >&2
    exit 2
}

MEM="${CAPPED_MEM:-2G}"
NAME="capped-$$"
while [ $# -gt 0 ]; do
    case "$1" in
        -m)
            [ $# -ge 2 ] || usage
            MEM="$2"
            shift 2
            ;;
        -n)
            [ $# -ge 2 ] || usage
            NAME="$2"
            shift 2
            ;;
        --)
            shift
            break
            ;;
        -h | --help) usage ;;
        *) break ;;
    esac
done
[ $# -gt 0 ] || usage

if ! systemd-run --user --scope -q -p "MemoryMax=$MEM" -p MemorySwapMax=0 -p OOMPolicy=kill true >/dev/null 2>&1; then
    echo "capped: cannot create a cgroup (no user systemd session?): refusing to run '$1' uncapped." >&2
    echo "capped: set CAPPED_ALLOW_UNCAPPED=1 to override." >&2
    [ "${CAPPED_ALLOW_UNCAPPED:-0}" = 1 ] || exit 126
    echo "capped: RUNNING UNCAPPED by override" >&2
    exec "$@"
fi

# The wrapper runs inside the fresh cgroup: switch on oom.group for
# it (best effort: reported, not fatal, if the knob is not writable),
# then exec the command so the command is the group's main process.
WRAP='cg=/sys/fs/cgroup$(cut -d: -f3 /proc/self/cgroup)
if ! echo 1 > "$cg/memory.oom.group" 2>/dev/null; then
    echo "capped: warning: cannot set memory.oom.group on $cg (a runaway child will be killed alone)" >&2
fi
exec "$0" "$@"'

# shellcheck disable=SC2086  # the command word-splits on purpose
systemd-run --user --scope -q \
    --unit="$NAME" \
    -p "MemoryMax=$MEM" \
    -p MemorySwapMax=0 \
    -p OOMPolicy=kill \
    bash -c "$WRAP" "$@"
rc=$?
if [ "$rc" -eq 137 ] || [ "$rc" -eq 134 ]; then
    echo "capped: killed by the memory limit (MemoryMax=$MEM, unit $NAME): exit $rc. The cgroup is gone; nothing else was affected." >&2
fi
exit "$rc"
