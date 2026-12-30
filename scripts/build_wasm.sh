#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"

export PATH="${ROOT}/.toolchain/bin:${HOME}/.cargo/bin:${PATH}"

OFFLINE_MODE=0
if [ "${CARGO_NET_OFFLINE:-false}" = "true" ] || [ "${NPM_OFFLINE:-0}" = "1" ]; then
  OFFLINE_MODE=1
fi

WASM_OPT=""
if [ -n "${WASM_OPT_BIN:-}" ]; then
  if [ ! -x "${WASM_OPT_BIN}" ]; then
    echo "ERROR: WASM_OPT_BIN=${WASM_OPT_BIN} is not executable" >&2
    exit 1
  fi
  WASM_OPT="${WASM_OPT_BIN}"
elif [ -x "${ROOT}/.toolchain/binaryen/bin/wasm-opt" ]; then
  WASM_OPT="${ROOT}/.toolchain/binaryen/bin/wasm-opt"
elif command -v wasm-opt >/dev/null 2>&1; then
  WASM_OPT="$(command -v wasm-opt)"
elif [ "${OFFLINE_MODE}" -eq 1 ]; then
  if [ "${REQUIRE_WASM_OPT:-0}" = "1" ]; then
    echo "ERROR: REQUIRE_WASM_OPT=1 set offline and no wasm-opt found; set WASM_OPT_BIN or pre-stage .toolchain/binaryen/bin/wasm-opt" >&2
    exit 1
  fi
  WASM_OPT=""
else
  # Online mode without pre-staged wasm-opt downloads the SHA-pinned binaryen toolchain.
  "${ROOT}/scripts/install_toolchain.sh" wasm
  WASM_OPT="${ROOT}/.toolchain/binaryen/bin/wasm-opt"
fi

CARGO_TC=""
if command -v rustup >/dev/null 2>&1; then
  TOOLCHAIN_LIST="$(rustup toolchain list)"
  case "${TOOLCHAIN_LIST}" in
    1.85.0*|*$'\n'1.85.0*) CARGO_TC="+1.85.0" ;;
  esac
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
META_JSON="${ROOT}/dist/wasm-build-meta.json"

RAW_BYTES=$(wc -c < "${RAW_WASM}" | tr -d ' ')
if [ -n "${WASM_OPT}" ]; then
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
  WASM_OPT_APPLIED="true"
  BUDGET_BYTES=409600
  BUDGET_LABEL="400 KiB (wasm-opt)"
else
  echo "==> Offline mode without wasm-opt: copying rustc -Oz/LTO WASM output directly"
  cp "${RAW_WASM}" "${OUT_WASM}"
  WASM_OPT_APPLIED="false"
  BUDGET_BYTES=524288
  BUDGET_LABEL="512 KiB (raw rustc -Oz/LTO)"
fi

FINAL_BYTES=$(wc -c < "${OUT_WASM}" | tr -d ' ')
cat > "${META_JSON}" <<EOF
{
  "wasm_opt_applied": ${WASM_OPT_APPLIED},
  "raw_bytes": ${RAW_BYTES},
  "final_bytes": ${FINAL_BYTES},
  "budget_bytes": ${BUDGET_BYTES}
}
EOF

echo "==> WASM size: raw=${RAW_BYTES} B, final=${FINAL_BYTES} B, wasm_opt_applied=${WASM_OPT_APPLIED}"

if [ "${FINAL_BYTES}" -ge "${BUDGET_BYTES}" ]; then
  echo "ERROR: ${OUT_WASM} (${FINAL_BYTES} B) exceeds ${BUDGET_BYTES} B (${BUDGET_LABEL}) budget" >&2
  exit 1
fi
