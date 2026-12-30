#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"

export PATH="${ROOT}/.toolchain/bin:${HOME}/.cargo/bin:${PATH}"

WASM_OPT=""
if [ -n "${WASM_OPT_BIN:-}" ]; then
  if [ ! -x "${WASM_OPT_BIN}" ]; then
    echo "ERROR: WASM_OPT_BIN=${WASM_OPT_BIN} is not executable" >&2
    exit 1
  fi
  WASM_OPT="${WASM_OPT_BIN}"
elif [ "${CARGO_NET_OFFLINE:-false}" = "true" ]; then
  if [ -x "${ROOT}/.toolchain/binaryen/bin/wasm-opt" ]; then
    WASM_OPT="${ROOT}/.toolchain/binaryen/bin/wasm-opt"
  elif command -v wasm-opt >/dev/null 2>&1; then
    WASM_OPT="$(command -v wasm-opt)"
  else
    echo "ERROR: CARGO_NET_OFFLINE=true and no wasm-opt found; set WASM_OPT_BIN or pre-stage .toolchain/binaryen/bin/wasm-opt" >&2
    exit 1
  fi
else
  "${ROOT}/scripts/install_toolchain.sh" wasm
  WASM_OPT="${ROOT}/.toolchain/binaryen/bin/wasm-opt"
fi

CARGO_TC="+1.85.0"
if ! command -v rustup >/dev/null 2>&1 || ! rustup toolchain list | grep -q '^1\.85\.0'; then
  CARGO_TC=""
fi

echo "==> Building raft-wasm for wasm32-unknown-unknown (${CARGO_TC:-default})"
cargo ${CARGO_TC} build \
  -p raft-wasm \
  --target wasm32-unknown-unknown \
  --release \
  --locked

TARGET_DIR="${CARGO_TARGET_DIR:-${ROOT}/target}"
RAW_WASM="${TARGET_DIR}/wasm32-unknown-unknown/release/raft_wasm.wasm"
mkdir -p "${ROOT}/dist"
OUT_WASM="${ROOT}/dist/raft_stage.wasm"

echo "==> Optimizing WASM with wasm-opt -Oz --converge (${WASM_OPT})"
"${WASM_OPT}" \
  -Oz \
  --converge \
  --strip-debug \
  --strip-producers \
  --enable-bulk-memory \
  --enable-sign-ext \
  --enable-mutable-globals \
  "${RAW_WASM}" -o "${OUT_WASM}"

RAW_BYTES=$(wc -c < "${RAW_WASM}")
OPT_BYTES=$(wc -c < "${OUT_WASM}")
echo "==> WASM size: raw=${RAW_BYTES} B, optimized=${OPT_BYTES} B"

if [ "${OPT_BYTES}" -ge 327680 ]; then
  echo "ERROR: ${OUT_WASM} (${OPT_BYTES} B) exceeds 327,680 B (320 KiB) budget" >&2
  exit 1
fi
