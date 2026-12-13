#!/usr/bin/env bash
# Shared OpenAPI -> TypeScript schema generator invoked by both
# scripts/regenerate-openapi.sh and scripts/check-openapi-drift.sh so CLI flags
# cannot diverge across regeneration and drift checks.
set -euo pipefail

if [[ $# -ne 2 ]]; then
  echo "Usage: $0 <input-openapi-json> <output-ts-path>" >&2
  exit 2
fi

INPUT_SPEC="$1"
OUTPUT_TS="$2"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

if command -v pnpm >/dev/null 2>&1; then
  PNPM_CMD=(pnpm)
elif command -v corepack >/dev/null 2>&1; then
  PNPM_CMD=(corepack pnpm)
else
  echo "error: neither pnpm nor corepack is installed in PATH" >&2
  exit 1
fi

"${PNPM_CMD[@]}" --dir "${REPO_ROOT}/apps/web" exec openapi-typescript "${INPUT_SPEC}" -o "${OUTPUT_TS}"
