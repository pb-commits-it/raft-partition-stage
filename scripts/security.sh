#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "${ROOT}"

export PATH="${ROOT}/.toolchain/bin:${HOME}/.cargo/bin:${PATH}"

forbid_grep() {
  local desc="$1"
  shift
  local rc=0
  if grep "$@"; then
    rc=0
  else
    rc=$?
  fi
  if [ "${rc}" -eq 0 ]; then
    echo "ERROR: ${desc}" >&2
    exit 1
  elif [ "${rc}" -ne 1 ]; then
    echo "ERROR: grep failed with rc=${rc} while checking: ${desc}" >&2
    exit 1
  fi
}

OFFLINE=0
for arg in "$@"; do
  case "${arg}" in
    --offline) OFFLINE=1 ;;
    *)
      echo "ERROR: unknown argument for security.sh: ${arg}" >&2
      exit 2
      ;;
  esac
done

if [ "${CARGO_NET_OFFLINE:-false}" = "true" ] || [ "${NPM_OFFLINE:-0}" = "1" ]; then
  OFFLINE=1
fi

REQUIRE_TOOLS="${REQUIRE_SECURITY_TOOLS:-0}"
if [ "${OFFLINE}" -eq 0 ]; then
  REQUIRE_TOOLS=1
fi

echo "==> Structural security checks (offline-safe)"
if [ -d "${ROOT}/.github/workflows" ] || [ -d "${ROOT}/.github" ]; then
  echo "ERROR: .github directory must not exist" >&2
  exit 1
fi
if ! grep -q '^#!\[forbid(unsafe_code)\]' "${ROOT}/crates/raft-core/src/lib.rs"; then
  echo "ERROR: crates/raft-core/src/lib.rs must declare #![forbid(unsafe_code)]" >&2
  exit 1
fi
forbid_grep "forbidden DOM sink found in web/src" \
  -rnE '\b(innerHTML|outerHTML|insertAdjacentHTML|document\.write)\b' "${ROOT}/web/src"

node -e '
  import fs from "node:fs";
  const pkg = JSON.parse(fs.readFileSync(process.argv[1], "utf8"));
  if (Object.keys(pkg.dependencies || {}).length !== 0) {
    throw new Error("web/package.json must maintain zero runtime dependencies");
  }
' "${ROOT}/web/package.json"

if [ "${OFFLINE}" -eq 0 ]; then
  "${ROOT}/scripts/install_toolchain.sh" security
fi

if command -v gitleaks >/dev/null 2>&1; then
  echo "==> gitleaks dir"
  gitleaks dir --config "${ROOT}/.gitleaks.toml" --redact --exit-code 1 --no-banner "${ROOT}"
  if [ -d "${ROOT}/.git" ] || [ -f "${ROOT}/.git" ]; then
    echo "==> gitleaks git"
    gitleaks git --config "${ROOT}/.gitleaks.toml" --redact --exit-code 1 --no-banner "${ROOT}"
  fi
elif [ "${REQUIRE_TOOLS}" = "1" ]; then
  echo "ERROR: gitleaks is required when REQUIRE_SECURITY_TOOLS=1 or online mode is active" >&2
  exit 1
else
  echo "OFFLINE_NOTICE: gitleaks not staged; run REQUIRE_SECURITY_TOOLS=1 ./scripts/security.sh before release"
fi

if command -v cargo-audit >/dev/null 2>&1; then
  echo "==> cargo-audit"
  if [ -n "${RUSTSEC_DB:-}" ] && [ -d "${RUSTSEC_DB}" ]; then
    cargo-audit audit --no-fetch --db "${RUSTSEC_DB}" --deny warnings
  elif [ "${OFFLINE}" -eq 1 ]; then
    if [ "${REQUIRE_TOOLS}" = "1" ]; then
      echo "ERROR: offline cargo-audit requires RUSTSEC_DB pointing to a local advisory-db checkout" >&2
      exit 1
    else
      echo "OFFLINE_NOTICE: RUSTSEC_DB not staged; run REQUIRE_SECURITY_TOOLS=1 ./scripts/security.sh before release"
    fi
  else
    cargo-audit audit --deny warnings
  fi
elif [ "${REQUIRE_TOOLS}" = "1" ]; then
  echo "ERROR: cargo-audit is required when REQUIRE_SECURITY_TOOLS=1 or online mode is active" >&2
  exit 1
else
  echo "OFFLINE_NOTICE: cargo-audit not staged; run REQUIRE_SECURITY_TOOLS=1 ./scripts/security.sh before release"
fi

if [ -f "${ROOT}/web/package-lock.json" ]; then
  if [ "${OFFLINE}" -eq 1 ]; then
    echo "==> offline mode: skipping online npm registry audit; zero runtime dependencies verified"
  else
    echo "==> npm audit (production dependencies)"
    npm audit --prefix "${ROOT}/web" --omit=dev --audit-level=high
    echo "==> npm audit (all dependencies)"
    npm audit --prefix "${ROOT}/web" --audit-level=high
  fi
fi

echo "security.sh: ALL CHECKS PASSED"
