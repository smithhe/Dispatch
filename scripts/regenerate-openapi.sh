#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

cd "${REPO_ROOT}"

echo "==> Exporting OpenAPI v3.1 specification to openapi/dispatch.v1.json..."
cargo run --locked -p dispatch-server --bin export-openapi -- --output "${REPO_ROOT}/openapi/dispatch.v1.json"

echo "==> Generating TypeScript API types in apps/web/src/api/generated/schema.ts..."
pnpm --dir "${REPO_ROOT}" --filter @dispatch/web generate:api

echo "==> OpenAPI specification and TypeScript types regenerated."
