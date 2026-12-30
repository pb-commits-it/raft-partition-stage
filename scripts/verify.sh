#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"

export PATH="${ROOT}/.toolchain/bin:${HOME}/.cargo/bin:${PATH}"

if [ -d "${ROOT}/.github/workflows" ]; then
  echo "ERROR: .github/workflows must not exist" >&2
  exit 1
fi

echo "==> Hygiene checks: no unsafe blocks in raft-core or raft-wasm"
if ! grep -q '^#!\[forbid(unsafe_code)\]' "${ROOT}/crates/raft-core/src/lib.rs"; then
  echo "ERROR: crates/raft-core/src/lib.rs must declare #![forbid(unsafe_code)]" >&2
  exit 1
fi
for crate in raft-core raft-wasm; do
  if grep -rnE '\bunsafe\s*(\{|fn\b|impl\b|trait\b|extern\b)' "${ROOT}/crates/${crate}/src"; then
    echo "ERROR: unsafe code found in crates/${crate}/src" >&2
    exit 1
  fi
done

echo "==> Hygiene checks: no unwrap/expect/panic macros in library or WASM sources"
if grep -rnE --exclude-dir=bin '(\.(unwrap|expect)\(|\b(panic|todo|unimplemented|unreachable)!\()' \
  "${ROOT}/crates/raft-core/src" "${ROOT}/crates/raft-wasm/src"; then
  echo "ERROR: forbidden panic/unwrap/expect call found in library or WASM source" >&2
  exit 1
fi

echo "==> Hygiene checks: no internal review-tag annotations in public sources"
if grep -rnE '\((C|H|M|L)[0-9]+(,\s*(C|H|M|L)[0-9]+)*\)|\b(C|H|M|L)[0-9]+\s+regression\b|regression for [CHML][0-9]+' \
  "${ROOT}/crates" "${ROOT}/tools" "${ROOT}/web/src" "${ROOT}/scripts" "${ROOT}/README.md"; then
  echo "ERROR: internal review-tag annotation found in public source" >&2
  exit 1
fi

echo "==> Hygiene checks: no forbidden DOM sinks in web/src"
if grep -rnE '\b(innerHTML|outerHTML|insertAdjacentHTML|document\.write)\b' "${ROOT}/web/src"; then
  echo "ERROR: forbidden DOM sink found in web/src" >&2
  exit 1
fi

run_rust_checks() {
  local tc="$1"
  echo "==> Rust format check (${tc})"
  cargo "${tc}" fmt --all -- --check

  echo "==> Rust clippy (${tc})"
  cargo "${tc}" clippy --workspace --all-targets --locked -- -D warnings

  echo "==> Rust workspace tests (${tc})"
  cargo "${tc}" test --workspace --locked

  echo "==> Rust wasm32-unknown-unknown release build (${tc})"
  cargo "${tc}" build -p raft-wasm --target wasm32-unknown-unknown --release --locked
}

if ! command -v rustup >/dev/null 2>&1; then
  echo "ERROR: rustup is required for MSRV 1.85.0 + stable verification" >&2
  exit 1
fi

if ! rustup toolchain list | grep -q '^1\.85\.0'; then
  echo "ERROR: pinned MSRV toolchain 1.85.0 is not installed" >&2
  exit 1
fi

if ! rustup toolchain list | grep -q '^stable'; then
  echo "ERROR: stable Rust toolchain is not installed" >&2
  exit 1
fi

run_rust_checks "+1.85.0"
run_rust_checks "+stable"

echo "==> Build native x86_64 trace-hash oracle"
cargo +1.85.0 build -p raft-core --bin raft_hash --release --locked

echo "==> Build & optimize WASM artifact"
"${ROOT}/scripts/build_wasm.sh"

echo "==> Headless Node.js WASM + live x86_64==wasm32 parity verification"
node "${ROOT}/tools/test_wasm_headless.mjs" "${ROOT}/dist/raft_stage.wasm"

echo "==> Release hygiene, OFL font table, SVG metadata & benchmark contract verification"
node "${ROOT}/tools/test_release_hygiene.mjs" "${ROOT}/dist/raft_stage.wasm"

echo "==> Web TypeScript typecheck & offline bundle build"
if [ "${CARGO_NET_OFFLINE:-false}" = "true" ] || [ "${NPM_OFFLINE:-0}" = "1" ]; then
  if ! npm --prefix "${ROOT}/web" ci --offline --include=dev --ignore-scripts; then
    if [ -d "${ROOT}/web/node_modules/esbuild" ] \
      && [ -d "${ROOT}/web/node_modules/typescript" ] \
      && [ -d "${ROOT}/web/node_modules/axe-core" ]; then
      echo "==> Offline npm cache miss; reusing pre-staged web/node_modules"
    else
      echo "ERROR: offline npm ci failed and required devDependencies are absent in web/node_modules" >&2
      exit 1
    fi
  fi
else
  npm --prefix "${ROOT}/web" ci --include=dev --ignore-scripts
fi
npm --prefix "${ROOT}/web" run build

echo "==> Live Chrome DOM + WASM + CSP + axe-core verification"
node "${ROOT}/tools/test_wasm_dom.mjs" "${ROOT}/web/dist"

echo "==> End-to-end 6-preset, fault-injector, Seed URL reload & 4-drawer axe verification"
node "${ROOT}/tools/test_ui_scenarios.mjs" "${ROOT}/web/dist"

echo "==> 12-state CDP + axe-core + >=44px + 3-font + embedded-WOFF2 SVG headroom verification"
node "${ROOT}/tools/verify_ui_cdp.mjs" "${ROOT}/web/dist"

echo "verify.sh: ALL CHECKS PASSED"
