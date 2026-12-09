#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

SPEC_PATH="${REPO_ROOT}/openapi/dispatch.v1.json"
TS_SCHEMA_PATH="${REPO_ROOT}/apps/web/src/api/generated/schema.ts"

TMP_DIR="$(mktemp -d)"
cleanup() {
  rm -rf "${TMP_DIR}"
}
trap cleanup EXIT

TMP_SPEC="${TMP_DIR}/dispatch.v1.json"
TMP_TS_SCHEMA="${TMP_DIR}/schema.ts"

cd "${REPO_ROOT}"

echo "==> Exporting OpenAPI v3.1 specification to temporary file..."
cargo run --locked -p dispatch-server --bin export-openapi -- --output "${TMP_SPEC}"

echo "==> Generating TypeScript API types to temporary file..."
pnpm --dir "${REPO_ROOT}/apps/web" exec openapi-typescript "${TMP_SPEC}" -o "${TMP_TS_SCHEMA}"

DRIFT=0

if [[ ! -f "${SPEC_PATH}" ]]; then
  echo "error: committed OpenAPI specification is missing: ${SPEC_PATH}" >&2
  DRIFT=1
elif ! diff -u "${SPEC_PATH}" "${TMP_SPEC}"; then
  echo "error: openapi/dispatch.v1.json is out of date." >&2
  DRIFT=1
fi

if [[ ! -f "${TS_SCHEMA_PATH}" ]]; then
  echo "error: committed TypeScript API schema is missing: ${TS_SCHEMA_PATH}" >&2
  DRIFT=1
elif ! diff -u "${TS_SCHEMA_PATH}" "${TMP_TS_SCHEMA}"; then
  echo "error: apps/web/src/api/generated/schema.ts is out of date." >&2
  DRIFT=1
fi

if [[ "${DRIFT}" -ne 0 ]]; then
  echo "" >&2
  echo "OpenAPI drift detected. Run ./scripts/regenerate-openapi.sh and commit the updated files." >&2
  exit 1
fi

echo "==> OpenAPI specification and TypeScript types are up to date."
