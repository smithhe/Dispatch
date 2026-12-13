#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

SPEC_PATH="${REPO_ROOT}/openapi/dispatch.v1.json"
TS_SCHEMA_PATH="${REPO_ROOT}/apps/web/src/api/generated/schema.ts"

cd "${REPO_ROOT}"

echo "==> Exporting OpenAPI v3.1 specification to openapi/dispatch.v1.json..."
cargo run --locked -p dispatch-server --bin export-openapi -- --output "${SPEC_PATH}"

echo "==> Generating TypeScript API types in apps/web/src/api/generated/schema.ts..."
"${SCRIPT_DIR}/generate-web-api-types.sh" "${SPEC_PATH}" "${TS_SCHEMA_PATH}"

echo "==> OpenAPI specification and TypeScript types regenerated."
