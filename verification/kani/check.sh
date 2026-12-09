#!/usr/bin/env bash
set -euo pipefail

# Run all Kani formal-verification proof harnesses in `crates/dispatch-core`.
#
# Usage:
#   ./verification/kani/check.sh                   # parallel with -j ${KANI_JOBS:-2}
#   ./verification/kani/check.sh --sequential      # single-threaded verbose output
#   ./verification/kani/check.sh --harness <name>  # run a single harness filter

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"

if ! command -v cargo-kani >/dev/null 2>&1; then
  echo "error: cargo-kani is not installed in PATH." >&2
  echo "Install in user space with:" >&2
  echo "  cargo install --locked kani-verifier && cargo kani setup" >&2
  exit 1
fi

SEQUENTIAL=0
EXTRA_ARGS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --sequential)
      SEQUENTIAL=1
      shift
      ;;
    *)
      EXTRA_ARGS+=("$1")
      shift
      ;;
  esac
done

cd "${REPO_ROOT}"

echo "==> Kani toolchain:"
cargo kani --version

if [[ "${SEQUENTIAL}" -eq 1 ]]; then
  echo "==> Running Kani proof harnesses sequentially (crates/dispatch-core)..."
  cargo kani -p dispatch-core ${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}
else
  # Default to 2 parallel jobs to bound peak CBMC solver memory on constrained hosts/runners;
  # callers may override via `KANI_JOBS=<n>`.
  JOBS="${KANI_JOBS:-2}"
  echo "==> Running Kani proof harnesses with -j ${JOBS} (crates/dispatch-core)..."
  cargo kani -p dispatch-core -j "${JOBS}" --output-format terse ${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}
fi
