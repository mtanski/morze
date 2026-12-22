#!/usr/bin/env bash
set -euo pipefail

# Multi-node Docker cluster and chaos E2E harness for morze.
# Uses plain `docker network` and `docker run` (no compose plugin needed).

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
IMAGE="morze-cluster:local"
BIN_DIR="$ROOT/target/release"
RUN_TAG="morze-e2e-$$"
NET="morze-e2e-net-$$"
SUBNET="172.30.0.0/24"
TMPDIR_E2E="$(mktemp -d "${TMPDIR:-/tmp}/morze-docker-e2e.XXXXXX")"
LEASE_TTL_MS=4000
CONTAINERS=()

log() {
    printf '[docker-e2e] %s\n' "$*"
}

die() {
    printf '[docker-e2e] ERROR: %s\n' "$*" >&2
    exit 1
}

cleanup() {
    local rc=$?
    set +e
    if [[ $rc -ne 0 ]]; then
        log "Failure detected (rc=$rc); dumping container status and tail logs"
        for name in "${CONTAINERS[@]}"; do
            if docker inspect "$name" >/dev/null 2>&1; then
                local state
                state="$(docker inspect -f '{{.State.Status}} (paused={{.State.Paused}})' "$name" 2>/dev/null || echo unknown)"
                printf '%s\n' "--- $name [$state] ---" >&2
                docker logs --tail 25 "$name" 2>&1 >&2 || true
            fi
        done
    fi
    for name in "${CONTAINERS[@]}"; do
        docker unpause "$name" >/dev/null 2>&1 || true
        docker rm -f "$name" >/dev/null 2>&1 || true
    done
    docker network rm "$NET" >/dev/null 2>&1 || true
    rm -rf "$TMPDIR_E2E"
    exit "$rc"
}
trap cleanup EXIT

ensure_binary() {
    local bin="$1"
    local manifest="$2"
    if [[ ! -x "$BIN_DIR/$bin" ]]; then
        log "Building missing release binary: $bin"
        BINDGEN_EXTRA_CLANG_ARGS="-I/usr/lib/gcc/x86_64-linux-gnu/15/include" \
            CARGO_TARGET_DIR="$ROOT/target" \
            cargo build --release --manifest-path "$ROOT/$manifest" --bin "$bin"
    fi
}

ensure_all_binaries() {
    ensure_binary "cnode" "cnode/Cargo.toml"
    ensure_binary "snode" "snode/Cargo.toml"
    ensure_binary "lfsnode" "lfsnode/Cargo.toml"
    ensure_binary "rnode" "rnode/Cargo.toml"
    ensure_binary "morze-ctl" "client/Cargo.toml"
}

ctl() {
    docker run --rm \
        --memory 512m \
        --security-opt seccomp=unconfined \
        --ulimit memlock=-1 \
        --network "$NET" \
        -v "$BIN_DIR:/usr/local/bin:ro" \
        -v "$TMPDIR_E2E:/cluster:ro" \
        "$IMAGE" \
        morze-ctl --anchor /cluster/anchor.json "$@"
}

wait_for() {
    local desc="$1"
    local timeout_s="$2"
    shift 2
    local deadline=$((SECONDS + timeout_s))
    while true; do
        if "$@" >/dev/null 2>&1; then
            return 0
        fi
        if (( SECONDS >= deadline )); then
            die "Timed out waiting for: $desc"
        fi
        sleep 1
    done
}

start_container() {
    local name="$1"
    local ip="$2"
    shift 2
    CONTAINERS+=("$name")
    docker run -d \
        --name "$name" \
        --memory 512m \
        --security-opt seccomp=unconfined \
        --ulimit memlock=-1 \
        --network "$NET" \
        --ip "$ip" \
        -v "$BIN_DIR:/usr/local/bin:ro" \
        -v "$TMPDIR_E2E:/cluster" \
        "$IMAGE" \
        "$@" >/dev/null
}

json_field() {
    python3 -c '
import json, sys
data = json.load(sys.stdin)
for key in sys.argv[1:]:
    if isinstance(data, list):
        data = data[int(key)]
    else:
        data = data[key]
print(data)
' "$@"
}

main() {
    command -v docker >/dev/null 2>&1 || die "docker not found"
    command -v python3 >/dev/null 2>&1 || die "python3 not found"

    ensure_all_binaries

    log "Building Docker image $IMAGE"
    docker build -t "$IMAGE" "$ROOT/docker"

    log "Creating bridge network $NET ($SUBNET)"
    docker network create --subnet "$SUBNET" "$NET" >/dev/null

    local peers="1=172.30.0.11:7001,2=172.30.0.12:7001,3=172.30.0.13:7001"
    log "Generating cluster anchor.json"
    docker run --rm \
        --memory 512m \
        -v "$BIN_DIR:/usr/local/bin:ro" \
        -v "$TMPDIR_E2E:/cluster" \
        "$IMAGE" \
        cnode init --peers "$peers" --out /cluster/anchor.json >/dev/null

    # Start 3 cnodes (Raft quorum)
    log "Starting 3 cnodes"
    for i in 1 2 3; do
        local ip="172.30.0.1$i"
        start_container "$RUN_TAG-cnode-$i" "$ip" \
            cnode serve \
            --id "$i" \
            --anchor /cluster/anchor.json \
            --data "/tmp/cnode-$i.redb" \
            --bind "$ip:7001"
    done

    wait_for "cnode Raft leader election" 30 \
        bash -c "docker run --rm --memory 512m --security-opt seccomp=unconfined --ulimit memlock=-1 --network '$NET' -v '$BIN_DIR:/usr/local/bin:ro' -v '$TMPDIR_E2E:/cluster:ro' '$IMAGE' morze-ctl --anchor /cluster/anchor.json status --json | python3 -c 'import json,sys; d=json.load(sys.stdin); sys.exit(0 if d.get(\"leader_id\") else 1)'"

    local status_json leader_id
    status_json="$(ctl status --json)"
    leader_id="$(printf '%s' "$status_json" | json_field leader_id)"
    log "Initial cnode Raft leader: cnode-$leader_id"

    # Start 7 snodes across 7 distinct racks
    log "Starting 7 snodes across 7 racks"
    for i in 1 2 3 4 5 6 7; do
        local ip="172.30.0.2$i"
        start_container "$RUN_TAG-snode-$i" "$ip" \
            snode --mem \
            --bind-ip "$ip" \
            --port 9000 \
            --cnode-anchor /cluster/anchor.json \
            --node-id "$i" \
            --rack "rack-$i"
    done

    wait_for "7 snodes registered" 30 \
        bash -c "docker run --rm --memory 512m --security-opt seccomp=unconfined --ulimit memlock=-1 --network '$NET' -v '$BIN_DIR:/usr/local/bin:ro' -v '$TMPDIR_E2E:/cluster:ro' '$IMAGE' morze-ctl --anchor /cluster/anchor.json nodes --json | python3 -c 'import json,sys; d=json.load(sys.stdin); sys.exit(0 if len(d) >= 7 else 1)'"
    log "All 7 snodes registered"

    # Create pool 1 allowing rep:3:2 and ec:5:2:4096
    log "Creating pool 1 (default rep:3:2, allowed rep:3:2,ec:5:2:4096)"
    ctl pool create \
        --id 1 \
        --name default \
        --domain rack \
        --default-protection rep:3:2 \
        --allowed rep:3:2,ec:5:2:4096 >/dev/null

    # Initialize FS root
    log "Initializing FS root on pool 1"
    ctl fs init --meta-pool 1 >/dev/null

    # Start 2 lfsnodes and 1 rnode
    log "Starting 2 lfsnodes (lease-ttl-ms=$LEASE_TTL_MS) and 1 rnode"
    for i in 1 2; do
        local ip="172.30.0.3$i"
        start_container "$RUN_TAG-lfsnode-$i" "$ip" \
            lfsnode \
            --id "$i" \
            --bind "$ip:8001" \
            --cnode-anchor /cluster/anchor.json \
            --lease-ttl-ms "$LEASE_TTL_MS"
    done

    start_container "$RUN_TAG-rnode-1" "172.30.0.41" \
        rnode \
        --id 1 \
        --cnode-anchor /cluster/anchor.json \
        --pool 1 \
        --poll-ms 1000

    wait_for "lfsnode registration and root shard lease" 30 \
        bash -c "docker run --rm --memory 512m --security-opt seccomp=unconfined --ulimit memlock=-1 --network '$NET' -v '$BIN_DIR:/usr/local/bin:ro' -v '$TMPDIR_E2E:/cluster:ro' '$IMAGE' morze-ctl --anchor /cluster/anchor.json fs ls / >/dev/null 2>&1 && docker run --rm --memory 512m --security-opt seccomp=unconfined --ulimit memlock=-1 --network '$NET' -v '$BIN_DIR:/usr/local/bin:ro' -v '$TMPDIR_E2E:/cluster:ro' '$IMAGE' morze-ctl --anchor /cluster/anchor.json fs shards --json | python3 -c 'import json,sys; d=json.load(sys.stdin); sys.exit(0 if any(s.get(\"leader_lfsnode\") for s in d) else 1)'"

    # Prepare payloads (small text + 64 KiB binary for multi-stripe ec:5:2:4096)
    printf 'hello from morze docker e2e\n' > "$TMPDIR_E2E/small.txt"
    python3 -c '
import sys
data = bytes((i * 37 + 13) % 256 for i in range(65536))
sys.stdout.buffer.write(data)
' > "$TMPDIR_E2E/ec_payload.bin"

    log "Writing /small.txt and /ec.bin"
    ctl fs put /small.txt --file /cluster/small.txt >/dev/null
    ctl fs put /ec.bin --file /cluster/ec_payload.bin >/dev/null

    log "Re-encoding /ec.bin to ec:5:2:4096"
    ctl fs reencode /ec.bin --protection ec:5:2:4096 >/dev/null

    log "Verifying initial readback of /small.txt and /ec.bin"
    ctl fs cat /small.txt > "$TMPDIR_E2E/small.out"
    cmp -s "$TMPDIR_E2E/small.txt" "$TMPDIR_E2E/small.out" || die "Initial /small.txt mismatch"
    ctl fs cat /ec.bin > "$TMPDIR_E2E/ec.out"
    cmp -s "$TMPDIR_E2E/ec_payload.bin" "$TMPDIR_E2E/ec.out" || die "Initial /ec.bin mismatch"

    # Chaos 1: docker kill the cnode Raft leader
    status_json="$(ctl status --json)"
    leader_id="$(printf '%s' "$status_json" | json_field leader_id)"
    log "CHAOS 1: docker kill cnode-$leader_id (Raft leader)"
    docker kill "$RUN_TAG-cnode-$leader_id" >/dev/null

    wait_for "new Raft leader after kill" 30 \
        bash -c "docker run --rm --memory 512m --security-opt seccomp=unconfined --ulimit memlock=-1 --network '$NET' -v '$BIN_DIR:/usr/local/bin:ro' -v '$TMPDIR_E2E:/cluster:ro' '$IMAGE' morze-ctl --anchor /cluster/anchor.json status --json | python3 -c 'import json,sys; d=json.load(sys.stdin); lid=d.get(\"leader_id\"); sys.exit(0 if lid and str(lid) != \"$leader_id\" else 1)'"

    local new_leader_id
    new_leader_id="$(ctl status --json | json_field leader_id)"
    log "Raft quorum survived: new leader is cnode-$new_leader_id"
    ctl fs cat /small.txt > "$TMPDIR_E2E/small_after_kill.out"
    cmp -s "$TMPDIR_E2E/small.txt" "$TMPDIR_E2E/small_after_kill.out" || die "/small.txt mismatch after leader kill"
    ctl fs cat /ec.bin > "$TMPDIR_E2E/ec_after_kill.out"
    cmp -s "$TMPDIR_E2E/ec_payload.bin" "$TMPDIR_E2E/ec_after_kill.out" || die "/ec.bin mismatch after leader kill"
    log "CHAOS 1 PASS: quorum status and fs cat succeeded"

    # Chaos 2: docker network disconnect 2 snodes
    log "CHAOS 2: docker network disconnect snode-1 and snode-2"
    local snode1_ip snode2_ip
    snode1_ip="$(docker inspect -f "{{with index .NetworkSettings.Networks \"$NET\"}}{{.IPAddress}}{{end}}" "$RUN_TAG-snode-1")"
    snode2_ip="$(docker inspect -f "{{with index .NetworkSettings.Networks \"$NET\"}}{{.IPAddress}}{{end}}" "$RUN_TAG-snode-2")"
    [[ -n "$snode1_ip" && -n "$snode2_ip" ]] || die "Could not inspect snode-1/snode-2 IPs"
    docker network disconnect "$NET" "$RUN_TAG-snode-1"
    docker network disconnect "$NET" "$RUN_TAG-snode-2"

    ctl fs cat /ec.bin > "$TMPDIR_E2E/ec_degraded.out"
    cmp -s "$TMPDIR_E2E/ec_payload.bin" "$TMPDIR_E2E/ec_degraded.out" || die "/ec.bin mismatch with 2 snodes disconnected"
    log "CHAOS 2 PASS: ec:5:2 file read back byte-for-byte with 2 snodes disconnected"

    docker network connect --ip "$snode1_ip" "$NET" "$RUN_TAG-snode-1"
    docker network connect --ip "$snode2_ip" "$NET" "$RUN_TAG-snode-2"

    # Chaos 3: docker pause the active lfsnode (real zombie freeze)
    local shards_json active_lfs
    shards_json="$(ctl fs shards --json)"
    active_lfs="$(printf '%s' "$shards_json" | python3 -c '
import json, sys
d = json.load(sys.stdin)
for s in d:
    if s.get("leader_lfsnode"):
        print(s["leader_lfsnode"])
        break
')"
    [[ -n "$active_lfs" ]] || die "Could not determine active lfsnode owner"
    log "CHAOS 3: docker pause lfsnode-$active_lfs (zombie freeze)"
    docker pause "$RUN_TAG-lfsnode-$active_lfs" >/dev/null

    local timeout_s=$(( (LEASE_TTL_MS / 1000) + 30 ))
    log "Polling up to ${timeout_s}s for lfsnode failover past lease expiry"
    wait_for "lfsnode failover to standby" "$timeout_s" \
        bash -c "docker run --rm --memory 512m --security-opt seccomp=unconfined --ulimit memlock=-1 --network '$NET' -v '$BIN_DIR:/usr/local/bin:ro' -v '$TMPDIR_E2E:/cluster:ro' '$IMAGE' morze-ctl --anchor /cluster/anchor.json fs ls / >/dev/null 2>&1 && docker run --rm --memory 512m --security-opt seccomp=unconfined --ulimit memlock=-1 --network '$NET' -v '$BIN_DIR:/usr/local/bin:ro' -v '$TMPDIR_E2E:/cluster:ro' '$IMAGE' morze-ctl --anchor /cluster/anchor.json fs shards --json | python3 -c 'import json,sys; d=json.load(sys.stdin); owners={str(s.get(\"leader_lfsnode\")) for s in d if s.get(\"leader_lfsnode\")}; sys.exit(0 if any(o != \"$active_lfs\" for o in owners) else 1)'"

    local new_lfs
    new_lfs="$(ctl fs shards --json | python3 -c '
import json, sys
d = json.load(sys.stdin)
for s in d:
    if s.get("leader_lfsnode"):
        print(s["leader_lfsnode"])
        break
')"
    log "Standby lfsnode-$new_lfs took over root shard"

    log "Unpausing zombie lfsnode-$active_lfs"
    docker unpause "$RUN_TAG-lfsnode-$active_lfs" >/dev/null
    sleep 2

    log "Running morze-ctl fs check --json"
    local check_json
    check_json="$(ctl fs check --json)"
    printf '%s' "$check_json" | python3 -c '
import json, sys
data = json.load(sys.stdin)
issues = data.get("issues", [])
if len(issues) != 0:
    print(f"fs check reported {len(issues)} issue(s): {issues}", file=sys.stderr)
    sys.exit(1)
' || die "morze-ctl fs check reported issues"
    log "CHAOS 3 PASS: failover and fs check succeeded"

    log "ALL DOCKER E2E CHECKS PASSED"
}

main "$@"
