#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
MORZE_DIR="${MORZE_DIR:-$(cd "${ROOT_DIR}/../morze" && pwd)}"

CAPNP_TOOL="${CAPNP_TOOL:-${MORZE_DIR}/bazel-bin/external/capnp-cpp+/src/capnp/capnp_tool}"
CAPNPC_RUST="${CAPNPC_RUST:-${MORZE_DIR}/bazel-bin/bazel/capnpc_rust}"

if [[ ! -x "${CAPNP_TOOL}" ]]; then
  echo "error: capnp_tool not found at ${CAPNP_TOOL}" >&2
  echo "build it with: (cd ${MORZE_DIR} && bazel build @capnp-cpp//src/capnp:capnp_tool)" >&2
  exit 1
fi

if [[ ! -x "${CAPNPC_RUST}" ]]; then
  echo "error: capnpc_rust not found at ${CAPNPC_RUST}" >&2
  echo "build it with: (cd ${MORZE_DIR} && bazel build //bazel:capnpc_rust)" >&2
  exit 1
fi

SCHEMA="${ROOT_DIR}/proto/morzedb_rpc.capnp"
OUT_DIR="${ROOT_DIR}/crates/proto/src/gen"
TMP_DIR="$(mktemp -d)"
trap 'rm -rf "${TMP_DIR}"' EXIT

mkdir -p "${OUT_DIR}"
"${CAPNP_TOOL}" compile --src-prefix="${ROOT_DIR}/proto" -o- "${SCHEMA}" \
  | CAPNPC_OUT_DIR="${TMP_DIR}" "${CAPNPC_RUST}"

cp -f "${TMP_DIR}/morzedb_rpc_capnp.rs" "${OUT_DIR}/morzedb_rpc_capnp.rs"
echo "Generated ${OUT_DIR}/morzedb_rpc_capnp.rs"
