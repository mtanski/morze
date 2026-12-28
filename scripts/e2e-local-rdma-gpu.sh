#!/usr/bin/env bash
# Reusable local end-to-end integration test runner for:
#   1. SoftRoCE (rdma_rxe over a temporary veth pair) kernel-verbs RDMA
#   2. Live CUDA GPU cluster E2E (disk-backed rep:3:2 + EC/ULRC recovery + span patch)
#   3. Live PyTorch CUDA E2E (save_state_dict/load_state_dict + EC/ULRC recovery)
#
# All test execution runs under scripts/capped.sh with explicit timeouts.
# Temporary rxe0 / veth / netns resources are always cleaned up via EXIT trap.
set -euo pipefail
export PATH="$PATH:/usr/sbin:/sbin"

abs_if_set() {
  local val="$1"
  if [[ -n "$val" ]]; then
    readlink -f "$val"
  fi
}

CAPPED_SH="$(abs_if_set "${MORZE_CAPPED_SH:-}")"
RXE_TEST_BIN_ENV="$(abs_if_set "${MORZE_RXE_TEST_BIN:-}")"
GPU_TEST_BIN_ENV="$(abs_if_set "${MORZE_GPU_TEST_BIN:-}")"
PY_NATIVE_SO_ENV="$(abs_if_set "${MORZE_PY_NATIVE_SO:-}")"
for _bin_var in MORZE_CNODE_BIN MORZE_SNODE_BIN MORZE_FSCK_BIN MORZE_LFSNODE_BIN MORZE_CTL_BIN; do
  if [[ -n "${!_bin_var:-}" ]]; then
    export "$_bin_var=$(readlink -f "${!_bin_var}")"
  fi
done

if [[ -n "${TEST_SRCDIR:-}" && -d "${TEST_SRCDIR}/_main" ]]; then
  REPO_ROOT="${TEST_SRCDIR}/_main"
else
  REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
fi
cd "$REPO_ROOT"

if [[ -z "$CAPPED_SH" ]]; then
  CAPPED_SH="$REPO_ROOT/scripts/capped.sh"
fi

DO_BUILD=1
RUN_RXE=1
RUN_GPU=1
RUN_PYTORCH=1
ALLOW_NO_CUDA=0

RXE_DEV="${MORZE_RXE_DEV:-rxe0}"
RXE_HOST_IF="${MORZE_RXE_HOST_IF:-morze-rxe0}"
RXE_NS_IF="${MORZE_RXE_NS_IF:-morze-rxe1}"
RXE_NS="${MORZE_RXE_NETNS:-morze-rxe-peer}"
RXE_HOST_IP="${MORZE_RXE_HOST_IP:-10.99.0.1}"
RXE_NS_IP="${MORZE_RXE_NS_IP:-10.99.0.2}"

usage() {
  cat <<'EOF'
Usage: bash scripts/e2e-local-rdma-gpu.sh [OPTIONS]

Options:
  --no-build        Skip building release binaries and pre-compiling test binaries
  --no-rxe          Skip the SoftRoCE (rdma_rxe + veth) kernel-verbs stage
  --no-gpu          Skip the Rust CUDA GPU cluster E2E stage
  --no-pytorch      Skip the PyTorch CUDA cluster E2E stage
  --only STAGE      Run only one stage: rxe, gpu, or pytorch
  --allow-no-cuda   Skip PyTorch CUDA stage instead of failing if torch/CUDA is missing
  -h, --help        Show this help message

Environment:
  MORZE_PYTORCH_PYTHON   Python interpreter with torch+CUDA (default: ./tmp/pytorch-venv/bin/python or python3)
  CARGO_TARGET_DIR       Cargo target directory (default: ./target)
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --no-build) DO_BUILD=0 ;;
    --no-rxe) RUN_RXE=0 ;;
    --no-gpu) RUN_GPU=0 ;;
    --no-pytorch) RUN_PYTORCH=0 ;;
    --allow-no-cuda) ALLOW_NO_CUDA=1 ;;
    --only)
      shift
      if [[ $# -eq 0 ]]; then
        echo "ERROR: --only requires one of: rxe, gpu, pytorch" >&2
        exit 2
      fi
      RUN_RXE=0
      RUN_GPU=0
      RUN_PYTORCH=0
      case "$1" in
        rxe) RUN_RXE=1 ;;
        gpu) RUN_GPU=1 ;;
        pytorch) RUN_PYTORCH=1 ;;
        *)
          echo "ERROR: unknown --only stage '$1' (expected rxe, gpu, or pytorch)" >&2
          exit 2
          ;;
      esac
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "ERROR: unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
  shift
done

TARGET_DIR="${CARGO_TARGET_DIR:-$REPO_ROOT/target}"
if [[ -n "${MORZE_PYTORCH_PYTHON:-}" ]]; then
  PY_BIN="$MORZE_PYTORCH_PYTHON"
elif [[ -x "$REPO_ROOT/tmp/pytorch-venv/bin/python" ]]; then
  PY_BIN="$REPO_ROOT/tmp/pytorch-venv/bin/python"
elif [[ -n "${BUILD_WORKSPACE_DIRECTORY:-}" && -x "$BUILD_WORKSPACE_DIRECTORY/tmp/pytorch-venv/bin/python" ]]; then
  PY_BIN="$BUILD_WORKSPACE_DIRECTORY/tmp/pytorch-venv/bin/python"
else
  PY_BIN="python3"
fi

RXE_ACTIVE=0
PY_STAGE_DIR=""
cleanup_rxe() {
  if [[ "$RXE_ACTIVE" -eq 1 ]]; then
    sudo rdma link delete "$RXE_DEV" 2>/dev/null || true
    sudo ip link delete "$RXE_HOST_IF" 2>/dev/null || true
    sudo ip netns delete "$RXE_NS" 2>/dev/null || true
    RXE_ACTIVE=0
  fi
  if [[ -n "$PY_STAGE_DIR" && -d "$PY_STAGE_DIR" ]]; then
    rm -rf "$PY_STAGE_DIR"
    PY_STAGE_DIR=""
  fi
}
trap cleanup_rxe EXIT

find_test_bin() {
  local pkg="$1"
  local test_name="$2"
  local bin
  bin="$(ls -t "$TARGET_DIR/debug/build/$pkg"/*/out/"${test_name}"-* 2>/dev/null | grep -v '\.d$' | head -n 1 || true)"
  if [[ -z "$bin" ]]; then
    bin="$(ls -t "$TARGET_DIR/debug/deps/${test_name}"-* 2>/dev/null | grep -v '\.d$' | head -n 1 || true)"
  fi
  printf '%s' "$bin"
}

if [[ "$DO_BUILD" -eq 1 ]]; then
  echo "=== build: release binaries + morze-py ==="
  PYO3_PYTHON="$PY_BIN" cargo build --release -p cnode -p snode -p lfsnode -p morze-ctl -p morze-py
  if [[ "$RUN_RXE" -eq 1 ]]; then
    echo "=== build: e2e_rdma_rxe ==="
    cargo test -p morze-snode-client --test e2e_rdma_rxe --no-run
  fi
  if [[ "$RUN_GPU" -eq 1 ]]; then
    echo "=== build: gpu_cluster_e2e ==="
    cargo test -p morze-gpu-rdma --test gpu_cluster_e2e --no-run
  fi
fi

COMPLETED=()

if [[ "$RUN_RXE" -eq 1 ]]; then
  if [[ -n "$RXE_TEST_BIN_ENV" ]]; then
    RXE_BIN="$RXE_TEST_BIN_ENV"
  else
    RXE_BIN="$(find_test_bin morze-snode-client e2e_rdma_rxe)"
  fi
  if [[ -z "$RXE_BIN" || ! -x "$RXE_BIN" ]]; then
    echo "ERROR: e2e_rdma_rxe test binary not found (rerun without --no-build)" >&2
    exit 1
  fi
  echo "=== stage 1: SoftRoCE ($RXE_DEV over $RXE_HOST_IF <-> $RXE_NS_IF) ==="
  RXE_ACTIVE=1
  sudo modprobe ib_uverbs rdma_rxe
  sudo ip netns delete "$RXE_NS" 2>/dev/null || true
  sudo ip link delete "$RXE_HOST_IF" 2>/dev/null || true
  sudo ip netns add "$RXE_NS"
  sudo ip link add "$RXE_HOST_IF" type veth peer name "$RXE_NS_IF"
  sudo ip link set "$RXE_NS_IF" netns "$RXE_NS"
  sudo ip addr add "${RXE_HOST_IP}/24" dev "$RXE_HOST_IF"
  sudo ip link set "$RXE_HOST_IF" up
  sudo ip netns exec "$RXE_NS" ip addr add "${RXE_NS_IP}/24" dev "$RXE_NS_IF"
  sudo ip netns exec "$RXE_NS" ip link set "$RXE_NS_IF" up
  sudo rdma link add "$RXE_DEV" type rxe netdev "$RXE_HOST_IF"
  rdma link show "${RXE_DEV}/1"
  sudo prlimit --memlock=unlimited --pid=$$
  MORZE_TEST_RDMA_DEV="$RXE_DEV" \
  MORZE_TEST_RDMA_IP="$RXE_HOST_IP" \
  timeout 180 bash "$CAPPED_SH" -m 4G -- "$RXE_BIN" --nocapture
  cleanup_rxe
  COMPLETED+=("rxe")
fi

if [[ "$RUN_GPU" -eq 1 ]]; then
  echo "=== stage 2: live CUDA GPU cluster E2E (rep:3:2 + EC + ULRC recovery) ==="
  if [[ -n "$GPU_TEST_BIN_ENV" ]]; then
    timeout 300 bash "$CAPPED_SH" -m 4G -- \
      "$GPU_TEST_BIN_ENV" --nocapture --test-threads=1
  else
    timeout 300 bash "$CAPPED_SH" -m 4G -- \
      cargo test -p morze-gpu-rdma --test gpu_cluster_e2e -- --nocapture --test-threads=1
  fi
  COMPLETED+=("gpu")
fi

if [[ "$RUN_PYTORCH" -eq 1 ]]; then
  echo "=== stage 3: Python unit tests + live PyTorch CUDA cluster E2E ==="
  if ! "$PY_BIN" -c "import torch; assert torch.cuda.is_available(), 'CUDA unavailable'" 2>/dev/null; then
    if [[ "$ALLOW_NO_CUDA" -eq 1 ]]; then
      echo "SKIP: torch/CUDA unavailable in $PY_BIN (--allow-no-cuda)"
    else
      echo "ERROR: torch with CUDA is unavailable in $PY_BIN (set MORZE_PYTORCH_PYTHON or pass --no-pytorch / --allow-no-cuda)" >&2
      exit 1
    fi
  else
    PY_PATH="client/lang/python"
    if [[ -n "$PY_NATIVE_SO_ENV" ]]; then
      PY_STAGE_DIR="$(mktemp -d)"
      mkdir -p "$PY_STAGE_DIR/morze"
      for pyf in client/lang/python/morze/*.py; do
        ln -sf "$(readlink -f "$pyf")" "$PY_STAGE_DIR/morze/$(basename "$pyf")"
      done
      ln -sf "$PY_NATIVE_SO_ENV" "$PY_STAGE_DIR/morze/_native.so"
      PY_PATH="$PY_STAGE_DIR"
    fi
    PYTHONPATH="$PY_PATH" timeout 120 bash "$CAPPED_SH" -m 2G -- \
      "$PY_BIN" -m unittest -v client/lang/python/tests/test_morze.py
    PYTHONPATH="$PY_PATH" timeout 300 bash "$CAPPED_SH" -m 6G -- \
      "$PY_BIN" -m unittest -v client/lang/python/tests/test_pytorch_cluster_e2e.py
    COMPLETED+=("pytorch")
  fi
fi

echo "=== OK: completed local E2E stages: ${COMPLETED[*]:-none} ==="
