#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"

export PATH="${ROOT}/.toolchain/bin:${HOME}/.cargo/bin:${PATH}"

OFFLINE=0
if [ "${CARGO_NET_OFFLINE:-false}" = "true" ] || [ "${NPM_OFFLINE:-0}" = "1" ]; then
  OFFLINE=1
fi

if [ "${OFFLINE}" -eq 1 ]; then
  for bin in gitleaks cargo-audit; do
    if ! command -v "${bin}" >/dev/null 2>&1; then
      echo "ERROR: offline security mode requires pre-staged ${bin} in .toolchain/bin or PATH" >&2
      exit 1
    fi
  done
else
  "${ROOT}/scripts/install_toolchain.sh" security
fi

echo "==> gitleaks dir"
gitleaks dir --config "${ROOT}/.gitleaks.toml" --redact --exit-code 1 --no-banner "${ROOT}"

if [ -d "${ROOT}/.git" ] || [ -f "${ROOT}/.git" ]; then
  echo "==> gitleaks git"
  gitleaks git --config "${ROOT}/.gitleaks.toml" --redact --exit-code 1 --no-banner "${ROOT}"
fi

echo "==> cargo-audit"
if [ -n "${RUSTSEC_DB:-}" ]; then
  cargo-audit audit --no-fetch --db "${RUSTSEC_DB}" --deny warnings
elif [ "${OFFLINE}" -eq 1 ]; then
  echo "ERROR: offline cargo-audit requires RUSTSEC_DB pointing to a local advisory-db checkout" >&2
  exit 1
else
  cargo-audit audit --deny warnings
fi

if [ -f "${ROOT}/web/package-lock.json" ]; then
  if [ "${OFFLINE}" -eq 1 ]; then
    echo "==> offline mode: skipping online npm registry audit; verifying zero runtime dependencies"
    node -e '
      import fs from "node:fs";
      const pkg = JSON.parse(fs.readFileSync(process.argv[1], "utf8"));
      if (Object.keys(pkg.dependencies || {}).length !== 0) {
        throw new Error("web/package.json must maintain zero runtime dependencies");
      }
    ' "${ROOT}/web/package.json"
  else
    echo "==> npm audit (production dependencies)"
    npm audit --prefix "${ROOT}/web" --omit=dev --audit-level=high
    echo "==> npm audit (all dependencies)"
    npm audit --prefix "${ROOT}/web" --audit-level=high
  fi
fi

echo "security.sh: ALL CHECKS PASSED"
