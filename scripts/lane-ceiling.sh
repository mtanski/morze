#!/usr/bin/env bash
# Single-lane (1 pinned CPU core) ceiling sweep across 4 default axes
# (plus optional `afxdp` axis comparing AF_XDP vs UDP at MTU 1500):
#   A. mem-4k   : 4 KiB PUT+GET and PUT-only on --mem (engine/transport IOPS)
#   B. nvme-4k  : 4 KiB cold reads on SB v5 read-store-4k (NVMe IOPS ceiling)
#   C. nvme-64k : 64 KiB cold reads on SB v5 read-store (NVMe GB/s ceiling)
#   D. mem-1m   : 1 MiB PUT+GET and PUT-only on --mem (large-block GB/s)
#   E. afxdp    : MTU 1500 AF_XDP vs UDP side-by-side (toggles morze1 GSO)
#
# Zero SSD writes (read-only on SB v5 stores, --mem otherwise).
# Runs every snode and snode-bench process inside a 4G systemd scope.
# Usage: bash scripts/lane-ceiling.sh [axis...]  (default: all)
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TARGET="${CARGO_TARGET_DIR:-$ROOT/target}"
SNODE="$TARGET/release/snode"
BENCH="$TARGET/release/snode-bench"
SRV_IP="10.77.0.1"
CLI_IP="10.77.0.2"
PORT="21248"
NS="morze-test"
STORE_64K="${READ_STORE_64K:-$HOME/scratch/integration/read-store/lane-0.img}"
STORE_4K="${READ_STORE_4K:-$HOME/scratch/integration/read-store-4k/lane-0.img}"
MTU="${MTU:-9000}"

for bin in "$SNODE" "$BENCH"; do
    [[ -x "$bin" ]] || { echo "missing $bin (run cargo build --release --bins)" >&2; exit 1; }
done

GSO_DISABLED=0
afxdp_gso_off() {
    if [[ "$GSO_DISABLED" -eq 0 ]]; then
        sudo -n ip netns exec "$NS" ethtool -K morze1 tx-udp-segmentation off >/dev/null
        GSO_DISABLED=1
    fi
}
afxdp_gso_restore() {
    if [[ "$GSO_DISABLED" -eq 1 ]]; then
        sudo -n ip netns exec "$NS" ethtool -K morze1 tx-udp-segmentation on >/dev/null 2>&1 || true
        GSO_DISABLED=0
    fi
}

cleanup() {
    sudo -n pkill -TERM snode 2>/dev/null || true
    afxdp_gso_restore
}

FAILURES=0

bash "$ROOT/scripts/integration.sh" up >/dev/null 2>&1
trap cleanup EXIT

run_case() {
    local label="$1" mode="$2" size="$3" chunks="$4" clients="$5" inflight="$6" extra_srv="${7:-}" extra_cli="${8:-}"
    local case_bearer="${CASE_BEARER:-udp}"
    local case_mtu="${CASE_MTU:-$MTU}"
    local log
    log="$(mktemp /tmp/ceiling.XXXXXX.log)"
    local srv_args=(--bearer "$case_bearer" --bind-ip "$SRV_IP" --port "$PORT" --mtu "$case_mtu")
    if [[ "$mode" == "mem" ]]; then
        srv_args+=(--mem)
    elif [[ "$mode" == "nvme-4k" ]]; then
        srv_args+=(--device "$STORE_4K")
    elif [[ "$mode" == "nvme-64k" ]]; then
        srv_args+=(--device "$STORE_64K")
    else
        echo "bad mode: $mode" >&2; rm -f "$log"; exit 2
    fi
    if [[ -n "$extra_srv" ]]; then
        read -r -a ea <<< "$extra_srv"
        srv_args+=("${ea[@]}")
    fi

    local srv_cpu_list="1"
    local cli_hi=$((1 + clients))
    local cli_cpu_list="2-${cli_hi}"

    sudo -n pkill -TERM snode 2>/dev/null || true
    sleep 0.1
    sudo -n systemd-run --scope -q -p MemoryMax=4G -p MemorySwapMax=0 -p OOMPolicy=kill \
        taskset -c "$srv_cpu_list" "$SNODE" "${srv_args[@]}" >"$log" 2>&1 &
    local spid=$!
    local ready=0
    for _ in $(seq 1 200); do
        if grep -q '^ready ' "$log" 2>/dev/null; then ready=1; break; fi
        sleep 0.02
    done
    if [[ "$ready" -ne 1 ]]; then
        printf "%-24s FAIL (server not ready)\n" "$label"
        cat "$log" | tail -n 5
        sudo -n kill -TERM "$spid" 2>/dev/null || true
        rm -f "$log"
        FAILURES=$((FAILURES + 1))
        return 0
    fi

    local srv_pid
    srv_pid="$(python3 -c 'import json,sys
for l in open(sys.argv[1]):
    if l.startswith("ready "):
        print(json.loads(l[6:])["pid"]); break' "$log")"

    # Warm-up on --mem only (page faults).
    local cli_args=(--server "$SRV_IP:$PORT" --bind-ip "$CLI_IP" --size "$size" --clients "$clients" --inflight "$inflight" --mtu "$case_mtu" --chunk-timeout-ms 5000)
    if [[ -n "$extra_cli" ]]; then
        read -r -a ca <<< "$extra_cli"
        cli_args+=("${ca[@]}")
    fi
    if [[ "$mode" == "mem" ]]; then
        timeout 20s bash "$ROOT/scripts/capped.sh" -m 4G -- \
            sudo -n ip netns exec "$NS" taskset -c "$cli_cpu_list" "$BENCH" --chunks "$((chunks < 8192 ? chunks : 8192))" "${cli_args[@]}" >/dev/null 2>&1 || true
    fi

    local b_utime_0 b_stime_0 s_utime_0 s_stime_0
    read -r s_utime_0 s_stime_0 < <(awk '{print $14, $15}' "/proc/$srv_pid/stat" 2>/dev/null || echo "0 0")

    local out rc
    out="$(timeout 35s bash "$ROOT/scripts/capped.sh" -m 4G -- \
        sudo -n ip netns exec "$NS" taskset -c "$cli_cpu_list" "$BENCH" --chunks "$chunks" "${cli_args[@]}" 2>&1)" && rc=0 || rc=$?

    local s_utime_1 s_stime_1
    read -r s_utime_1 s_stime_1 < <(awk '{print $14, $15}' "/proc/$srv_pid/stat" 2>/dev/null || echo "0 0")

    sudo -n kill -TERM "$srv_pid" 2>/dev/null || true
    for _ in $(seq 1 100); do
        if grep -q '^stats ' "$log" 2>/dev/null; then break; fi
        sleep 0.02
    done
    wait "$spid" 2>/dev/null || true

    local line
    line="$(printf '%s\n' "$out" | grep '^result ' | tail -n 1 || true)"
    if [[ "$rc" -ne 0 || -z "$line" ]]; then
        printf "%-24s FAIL (rc=%s)\n" "$label" "$rc"
        printf '%s\n' "$out" | tail -n 3
        rm -f "$log"
        FAILURES=$((FAILURES + 1))
        return 0
    fi

    if ! python3 - "$label" "$line" "$log" "$((s_utime_1 - s_utime_0 + s_stime_1 - s_stime_0))" <<'PY'
import json, sys, os
label, rline, log_path, srv_ticks = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4])
r = json.loads(rline[len("result "):])
hz = os.sysconf(os.sysconf_names["SC_CLK_TCK"])
srv_cpu_s = srv_ticks / hz
succ = r["succeeded"]
failed = r["failed"]
ops = r["ops_per_sec"]
gbs = r["gb_per_sec"]
wall_s = r["wall_ms"] / 1000.0
srv_us = (srv_cpu_s * 1e6 / succ) if succ else 0.0
p99_p = r["put_ms"]["p99"]
p99_g = r["get_ms"]["p99"]
st = {}
for l in open(log_path):
    if l.startswith("stats "):
        st = json.loads(l[len("stats "):])
busy = st.get("lane_busy_us_per_op", 0.0)
dev_r = st.get("dev_read_bytes", 0) / 1e9 / wall_s if wall_s else 0.0
dev_w = st.get("dev_write_bytes", 0) / 1e9 / wall_s if wall_s else 0.0
enters = 0
ie = st.get("io_enters") or {}
for v in (ie.get("sites") or {}).values():
    enters += v.get("submit", 0) + v.get("wait", 0) + v.get("both", 0)
epop = enters / succ if succ else 0.0
rx_err = st.get("rx_errors", 0)
tx_fail = st.get("tx_failed", 0)
flush_fail = st.get("lane_flush_failed", 0)
print(f"{label:<24} {ops:>9.0f} ops/s  {gbs:>5.2f} GB/s  devR={dev_r:>5.2f} devW={dev_w:>4.2f}  "
      f"p99={p99_p:>5.2f}/{p99_g:>5.2f}ms  srv={srv_us:>5.1f} busy={busy:>4.1f}us  "
      f"ent/op={epop:>4.2f}  ok={succ}/{succ+failed} err={rx_err}/{tx_fail}/{flush_fail}")
if failed > 0 or rx_err > 0 or tx_fail > 0 or flush_fail > 0:
    print(f"FAIL: {label}: failed={failed} rx_errors={rx_err} tx_failed={tx_fail} lane_flush_failed={flush_fail}", file=sys.stderr)
    sys.exit(1)
PY
    then
        FAILURES=$((FAILURES + 1))
    fi
    rm -f "$log"
}

if [[ $# -eq 0 ]]; then
    EXPLICIT_AXES=0
    AXES=(mem-4k nvme-4k nvme-64k mem-1m)
else
    EXPLICIT_AXES=1
    AXES=("$@")
fi

echo "=== Single-Lane Ceiling Sweep (1 pinned server core, MTU $MTU, load1=$(awk '{print $1}' /proc/loadavg)) ==="
for ax in "${AXES[@]}"; do
    echo ""
    echo "--- Axis: $ax ---"
    case "$ax" in
        mem-4k)
            run_case "mem-4k rw 4x16 (64)"   mem 4096 65536 4 16 "" ""
            run_case "mem-4k rw 8x8  (64)"   mem 4096 65536 8 8  "" ""
            run_case "mem-4k rw 8x16 (128)"  mem 4096 65536 8 16 "" ""
            run_case "mem-4k w  4x16 (64)"   mem 4096 65536 4 16 "" "--put-only"
            run_case "mem-4k w  8x16 (128)"  mem 4096 65536 8 16 "" "--put-only"
            ;;
        nvme-4k)
            if [[ ! -f "$STORE_4K" ]]; then
                echo "missing $STORE_4K" >&2
                if [[ "$EXPLICIT_AXES" -eq 1 ]]; then FAILURES=$((FAILURES + 1)); fi
                continue
            fi
            run_case "nvme-4k r 1x16 (16)"   nvme-4k 4096 900000 1 16 "" "--get-only"
            run_case "nvme-4k r 2x16 (32)"   nvme-4k 4096 900000 2 16 "" "--get-only"
            run_case "nvme-4k r 4x16 (64)"   nvme-4k 4096 900000 4 16 "" "--get-only"
            run_case "nvme-4k r 4x32 (128)"  nvme-4k 4096 900000 4 32 "" "--get-only"
            run_case "nvme-4k r 8x16 (128)"  nvme-4k 4096 900000 8 16 "" "--get-only"
            ;;
        nvme-64k)
            if [[ ! -f "$STORE_64K" ]]; then
                echo "missing $STORE_64K" >&2
                if [[ "$EXPLICIT_AXES" -eq 1 ]]; then FAILURES=$((FAILURES + 1)); fi
                continue
            fi
            run_case "nvme-64k r 1x16 (16)"  nvme-64k 65536 300000 1 16 "" "--get-only"
            run_case "nvme-64k r 2x16 (32)"  nvme-64k 65536 300000 2 16 "" "--get-only"
            run_case "nvme-64k r 4x16 (64)"  nvme-64k 65536 300000 4 16 "" "--get-only"
            run_case "nvme-64k r 4x32 (128)" nvme-64k 65536 300000 4 32 "" "--get-only"
            run_case "nvme-64k r 8x16 (128)" nvme-64k 65536 300000 8 16 "" "--get-only"
            run_case "nvme-64k r 4x16 nocrc" nvme-64k 65536 300000 4 16 "--no-verify-read-crc" "--get-only"
            run_case "nvme-64k r 8x16 nocrc" nvme-64k 65536 300000 8 16 "--no-verify-read-crc" "--get-only"
            ;;
        mem-1m)
            run_case "mem-1m rw 2x1 (2)"     mem 1048576 256 2 1 "" ""
            run_case "mem-1m rw 2x4 (8)"     mem 1048576 256 2 4 "" ""
            run_case "mem-1m rw 4x4 (16)"    mem 1048576 512 4 4 "" ""
            run_case "mem-1m rw 4x8 (32)"    mem 1048576 512 4 8 "" ""
            run_case "mem-1m w  4x4 (16)"    mem 1048576 512 4 4 "" "--put-only"
            run_case "mem-1m w  4x8 (32)"    mem 1048576 512 4 8 "" "--put-only"
            ;;
        afxdp)
            # Generic XDP on veth drops UDP_SEGMENT GSO frames, so turn
            # tx-udp-segmentation off on morze1 for the axis and restore
            # on exit (and via EXIT trap on error/interrupt).
            afxdp_gso_off
            CASE_MTU=1500 CASE_BEARER=udp   run_case "udp1500-1k rw 1x1 (1)"    mem 1024  32768 1 1  "" ""
            CASE_MTU=1500 CASE_BEARER=afxdp run_case "afxdp-1k   rw 1x1 (1)"    mem 1024  32768 1 1  "" ""
            CASE_MTU=1500 CASE_BEARER=udp   run_case "udp1500-4k rw 4x16 (64)"  mem 4096  32768 4 16 "" ""
            CASE_MTU=1500 CASE_BEARER=afxdp run_case "afxdp-4k   rw 4x16 (64)"  mem 4096  32768 4 16 "" ""
            CASE_MTU=1500 CASE_BEARER=udp   run_case "udp1500-64k rw 4x16 (64)" mem 65536 4096  4 16 "" ""
            CASE_MTU=1500 CASE_BEARER=afxdp run_case "afxdp-64k   rw 4x16 (64)" mem 65536 4096  4 16 "" ""
            if [[ -f "$STORE_4K" ]]; then
                CASE_MTU=1500 CASE_BEARER=udp   run_case "udp1500-nvme4k 4x16"  nvme-4k 4096 200000 4 16 "" "--get-only"
                CASE_MTU=1500 CASE_BEARER=afxdp run_case "afxdp-nvme4k   4x16"  nvme-4k 4096 200000 4 16 "" "--get-only"
            else
                echo "missing $STORE_4K (skipping nvme-4k AF_XDP)"
            fi
            if [[ -f "$STORE_64K" ]]; then
                CASE_MTU=1500 CASE_BEARER=udp   run_case "udp1500-nvme64k 2x16" nvme-64k 65536 20000 2 16 "" "--get-only"
                CASE_MTU=1500 CASE_BEARER=afxdp run_case "afxdp-nvme64k   2x16" nvme-64k 65536 20000 2 16 "" "--get-only"
            else
                echo "missing $STORE_64K (skipping nvme-64k AF_XDP)"
            fi
            afxdp_gso_restore
            ;;
        *)
            echo "unknown axis: $ax (mem-4k nvme-4k nvme-64k mem-1m afxdp)" >&2
            exit 2
            ;;
    esac
done

if [[ "$FAILURES" -ne 0 ]]; then
    echo "FAIL: $FAILURES lane-ceiling case(s) failed" >&2
    exit 1
fi
