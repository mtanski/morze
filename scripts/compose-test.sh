#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
COMPOSE_DIR="$ROOT/docker"
ACTIVE_COMPOSE=""
FALLBACK_NET=""
FALLBACK_CONTAINERS=()
FALLBACK_VOLUMES=()
FALLBACK_TMPDIR=""

usage() {
    printf 'usage: %s [clients|rdma|gpu|all]\n' "$0" >&2
}

log() {
    printf '[compose-test] %s\n' "$*"
}

die() {
    printf '[compose-test] ERROR: %s\n' "$*" >&2
    exit 1
}

teardown_active() {
    if [[ -n "$ACTIVE_COMPOSE" ]]; then
        docker compose -f "$ACTIVE_COMPOSE" down -v --remove-orphans >/dev/null 2>&1 || true
        ACTIVE_COMPOSE=""
    fi
    if (( ${#FALLBACK_CONTAINERS[@]} > 0 )); then
        docker rm -f "${FALLBACK_CONTAINERS[@]}" >/dev/null 2>&1 || true
        FALLBACK_CONTAINERS=()
    fi
    if [[ -n "$FALLBACK_NET" ]]; then
        docker network rm "$FALLBACK_NET" >/dev/null 2>&1 || true
        FALLBACK_NET=""
    fi
    if (( ${#FALLBACK_VOLUMES[@]} > 0 )); then
        docker volume rm -f "${FALLBACK_VOLUMES[@]}" >/dev/null 2>&1 || true
        FALLBACK_VOLUMES=()
    fi
    if [[ -n "$FALLBACK_TMPDIR" ]]; then
        rm -rf "$FALLBACK_TMPDIR" >/dev/null 2>&1 || true
        FALLBACK_TMPDIR=""
    fi
}

cleanup() {
    local rc=$?
    set +e
    teardown_active
    exit "$rc"
}
trap cleanup EXIT

run_clients_docker_fallback() {
    local image="morze-cluster:local"
    local run_id="morze-it-$$"
    local net="$run_id"
    local subnet="172.31.0.0/24"
    local cnode_peers="1=172.31.0.11:7001"
    local bin_dir="$ROOT/target/release"
    local tests_dir="$COMPOSE_DIR/tests"
    local py_dir="$ROOT/client/lang/python"
    local cpp_dir="$ROOT/client/lang/cpp"
    local ffi_inc_dir="$ROOT/client/lang/ffi/include"

    local vol_cluster="${run_id}-cluster"
    local vol_cnode1="${run_id}-cnode-1"
    local vol_snode1="${run_id}-snode-1"
    local vol_snode2="${run_id}-snode-2"
    local vol_snode3="${run_id}-snode-3"

    local c_init="${run_id}-cluster-init"
    local c_cnode1="${run_id}-cnode-1"
    local c_setup="${run_id}-cluster-setup"
    local c_lfsnode1="${run_id}-lfsnode-1"
    local c_pytest="${run_id}-pytest-clients"

    local common_args=(
        --memory 1g
        --security-opt seccomp=unconfined
        --ulimit memlock=-1
        -v "${bin_dir}:/usr/local/bin:ro"
    )

    log "docker compose plugin unavailable; running 'clients' via docker run fallback (${run_id})"
    log "Building ${image} from ${COMPOSE_DIR}/Dockerfile"
    docker build -t "$image" "$COMPOSE_DIR"

    FALLBACK_TMPDIR="$(mktemp -d "${TMPDIR:-/tmp}/${run_id}-XXXXXX")"
    docker network create --driver bridge --subnet "$subnet" "$net" >/dev/null
    FALLBACK_NET="$net"

    local v
    for v in "$vol_cluster" "$vol_cnode1" "$vol_snode1" "$vol_snode2" "$vol_snode3"; do
        docker volume create "$v" >/dev/null
        FALLBACK_VOLUMES+=("$v")
    done

    log "Initializing cnode cluster anchor"
    FALLBACK_CONTAINERS+=("$c_init")
    docker run --name "$c_init" \
        "${common_args[@]}" \
        -v "${vol_cluster}:/cluster" \
        "$image" \
        cnode init --peers "$cnode_peers" --out /cluster/anchor.json

    log "Starting cnode-1"
    FALLBACK_CONTAINERS+=("$c_cnode1")
    docker run -d --name "$c_cnode1" \
        --network "$net" --ip 172.31.0.11 \
        "${common_args[@]}" \
        -v "${vol_cluster}:/cluster:ro" \
        -v "${vol_cnode1}:/data" \
        "$image" \
        cnode serve --id 1 --anchor /cluster/anchor.json --data /data/cnode-1.redb --bind 172.31.0.11:7001 >/dev/null

    local idx ip vol cname
    for idx in 1 2 3; do
        ip="172.31.0.2${idx}"
        vol="${run_id}-snode-${idx}"
        cname="${run_id}-snode-${idx}"
        log "Starting snode-${idx} (${ip})"
        FALLBACK_CONTAINERS+=("$cname")
        docker run -d --name "$cname" \
            --network "$net" --ip "$ip" \
            "${common_args[@]}" \
            -v "${vol_cluster}:/cluster:ro" \
            -v "${vol}:/data" \
            "$image" \
            sh -c "set -eu
if [ ! -f /data/snode-${idx}.mzex ]; then
    snode-fsck format-extent /data/snode-${idx}.mzex --class nvme --shards 4 --unit-mib 4 --units 32 --meta-mib 16
fi
exec snode --device /data/snode-${idx}.mzex --lanes 1 --bind-ip ${ip} --port 9000 --cnode-anchor /cluster/anchor.json --node-id ${idx} --rack rack-${idx}" >/dev/null
    done

    log "Running cluster-setup (waiting for leader and 3 snodes)"
    FALLBACK_CONTAINERS+=("$c_setup")
    docker run --name "$c_setup" \
        --network "$net" --ip 172.31.0.15 \
        "${common_args[@]}" \
        -v "${vol_cluster}:/cluster:ro" \
        "$image" \
        sh -c 'set -eu
i=0
until morze-ctl --anchor /cluster/anchor.json status --json 2>/dev/null | python3 -c "import json,sys; d=json.load(sys.stdin); sys.exit(0 if d.get(\"leader_id\") else 1)"; do
    i=$((i + 1))
    [ "$i" -lt 30 ] || { echo "timed out waiting for cnode leader" >&2; exit 1; }
    sleep 1
done
i=0
until morze-ctl --anchor /cluster/anchor.json nodes --json 2>/dev/null | python3 -c "import json,sys; d=json.load(sys.stdin); sys.exit(0 if len(d) >= 3 else 1)"; do
    i=$((i + 1))
    [ "$i" -lt 30 ] || { echo "timed out waiting for 3 snodes" >&2; exit 1; }
    sleep 1
done
morze-ctl --anchor /cluster/anchor.json pool create --id 1 --name default --domain rack --default-protection rep:3:2 --allowed rep:3:2,rep:1:1 || true
morze-ctl --anchor /cluster/anchor.json fs init --meta-pool 1 || true'

    log "Starting lfsnode-1"
    FALLBACK_CONTAINERS+=("$c_lfsnode1")
    docker run -d --name "$c_lfsnode1" \
        --network "$net" --ip 172.31.0.31 \
        "${common_args[@]}" \
        -v "${vol_cluster}:/cluster:ro" \
        "$image" \
        lfsnode --id 1 --bind 172.31.0.31:8001 --cnode-anchor /cluster/anchor.json --lease-ttl-ms 4000 >/dev/null

    log "Running pytest -m clients -v"
    FALLBACK_CONTAINERS+=("$c_pytest")
    local rc=0
    docker run --name "$c_pytest" \
        --network "$net" --ip 172.31.0.50 \
        "${common_args[@]}" \
        -e MORZE_ANCHOR=/cluster/anchor.json \
        -e MORZE_EXPECT_SNODES=3 \
        -e MORZE_LFSNODE_ADDR=172.31.0.31:8001 \
        -e MORZE_FFI_LIB=/usr/local/bin/libmorze_ffi.so \
        -e PYTHONPATH=/opt/morze/python \
        -e LD_LIBRARY_PATH=/usr/local/bin \
        -e MORZE_CPP_INCLUDE=/opt/morze/cpp/include \
        -e MORZE_FFI_INCLUDE=/opt/morze/ffi/include \
        -e MORZE_SNODE_IMAGES=/snode-data/snode-1/snode-1.mzex,/snode-data/snode-2/snode-2.mzex,/snode-data/snode-3/snode-3.mzex \
        -v "${vol_cluster}:/cluster:ro" \
        -v "${tests_dir}:/tests:ro" \
        -v "${py_dir}:/opt/morze/python:ro" \
        -v "${cpp_dir}:/opt/morze/cpp:ro" \
        -v "${ffi_inc_dir}:/opt/morze/ffi/include:ro" \
        -v "${vol_snode1}:/snode-data/snode-1:ro" \
        -v "${vol_snode2}:/snode-data/snode-2:ro" \
        -v "${vol_snode3}:/snode-data/snode-3:ro" \
        -w /tests \
        "$image" \
        sh -c 'set -eu
mkdir -p /tmp/pypath
cp -r /opt/morze/python/morze /tmp/pypath/morze
if [ -f /usr/local/bin/lib_native.so ] && ! ls /tmp/pypath/morze/_native*.so >/dev/null 2>&1; then
    ln -s /usr/local/bin/lib_native.so /tmp/pypath/morze/_native.abi3.so
fi
export PYTHONPATH=/tmp/pypath
exec pytest -o cache_dir=/tmp/pytest_cache -m clients -v' || rc=$?

    if [[ $rc -ne 0 ]]; then
        log "pytest-clients failed (rc=${rc}); dumping service logs"
        local svc
        for svc in "$c_cnode1" "${run_id}-snode-1" "${run_id}-snode-2" "${run_id}-snode-3" "$c_lfsnode1"; do
            printf '[compose-test] --- logs: %s ---\n' "$svc" >&2
            docker logs "$svc" >&2 || true
        done
    fi

    teardown_active
    if [[ $rc -ne 0 ]]; then
        log "Suite 'clients' FAILED (rc=${rc})"
        return "$rc"
    fi
    log "Suite 'clients' PASSED"
    return 0
}

run_suite() {
    local name="$1"
    local compose_file="$COMPOSE_DIR/docker-compose.${name}.yml"
    local runner="pytest-${name}"

    if [[ ! -f "$compose_file" ]]; then
        die "missing compose file: $compose_file"
    fi

    if [[ "$name" == "rdma" && ! -e /dev/infiniband/uverbs0 ]]; then
        log "SKIP/FAIL: /dev/infiniband/uverbs0 is absent on host; load SoftRoCE with:"
        log "  sudo modprobe rdma_rxe && sudo rdma link add rxe0 type rxe netdev <iface>"
        return 2
    fi

    if ! docker compose version >/dev/null 2>&1; then
        if [[ "$name" == "clients" ]]; then
            run_clients_docker_fallback
            return $?
        fi
        die "docker compose plugin not available"
    fi

    log "Running suite '${name}' (${compose_file})"
    ACTIVE_COMPOSE="$compose_file"
    local rc=0
    docker compose -f "$compose_file" up --build --abort-on-container-exit --exit-code-from "$runner" || rc=$?
    teardown_active
    if [[ $rc -ne 0 ]]; then
        log "Suite '${name}' FAILED (rc=${rc})"
        return "$rc"
    fi
    log "Suite '${name}' PASSED"
    return 0
}

main() {
    if [[ $# -gt 1 ]]; then
        usage
        exit 2
    fi

    command -v docker >/dev/null 2>&1 || die "docker not found"

    local target="${1:-clients}"
    local overall=0

    case "$target" in
        clients|rdma|gpu)
            run_suite "$target" || overall=$?
            ;;
        all)
            for suite in clients rdma gpu; do
                if ! run_suite "$suite"; then
                    overall=1
                fi
            done
            ;;
        -h|--help)
            usage
            exit 0
            ;;
        *)
            usage
            exit 2
            ;;
    esac

    if [[ $overall -ne 0 ]]; then
        log "One or more suites failed (exit=${overall})"
        exit "$overall"
    fi
    log "All requested suites passed"
}

main "$@"
