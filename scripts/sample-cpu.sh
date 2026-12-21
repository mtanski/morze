#!/bin/bash
# sample-cpu.sh -- sample utime+stime (jiffies) of every snode and
# snode-bench process every 100 ms, into one log file.
# usage: sample-cpu.sh <logfile> <seconds>
# Observed only; run OUTSIDE the capped scope of the workload it watches.
set -u
OUT=${1:?logfile}; DUR=${2:?seconds}
end=$((SECONDS + DUR + 1))
: > "$OUT"
while [ "$SECONDS" -lt "$end" ]; do
    ts=$(date +%s.%N)
    for p in $(pgrep -x snode; pgrep -x snode-bench); do
        set -- $(awk '{print $14, $15}' "/proc/$p/stat" 2>/dev/null)
        [ -n "${1:-}" ] && echo "$ts $p $1 $2" >> "$OUT"
    done
    sleep 0.1
done
