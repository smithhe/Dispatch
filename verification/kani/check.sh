#!/usr/bin/env bash
set -euo pipefail

# Run all Kani formal-verification proof harnesses in `crates/dispatch-kernels`.
#
# Usage:
#   ./verification/kani/check.sh                   # parallel with -j ${KANI_JOBS:-2}
#   ./verification/kani/check.sh --sequential      # single-threaded verbose output
#   ./verification/kani/check.sh --harness <name>  # run a single harness filter

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/../.." && pwd)"
KANI_VERSION="${KANI_VERSION:-0.68.0}"

if ! command -v cargo-kani >/dev/null 2>&1; then
  echo "error: cargo-kani is not installed in PATH." >&2
  echo "Install in user space with:" >&2
  echo "  cargo install --locked --version ${KANI_VERSION} kani-verifier && cargo kani setup" >&2
  exit 1
fi

SEQUENTIAL=0
JOBS="${KANI_JOBS:-2}"
OUTPUT_FORMAT=""
EXTRA_ARGS=()
while [[ $# -gt 0 ]]; do
  case "$1" in
    --sequential)
      SEQUENTIAL=1
      shift
      ;;
    -j|--jobs)
      if [[ $# -lt 2 ]]; then
        echo "error: $1 requires a value" >&2
        exit 2
      fi
      JOBS="$2"
      shift 2
      ;;
    --jobs=*)
      JOBS="${1#--jobs=}"
      shift
      ;;
    -j=*)
      JOBS="${1#-j=}"
      shift
      ;;
    -j*)
      JOBS="${1#-j}"
      shift
      ;;
    --output-format)
      if [[ $# -lt 2 ]]; then
        echo "error: $1 requires a value" >&2
        exit 2
      fi
      OUTPUT_FORMAT="$2"
      shift 2
      ;;
    --output-format=*)
      OUTPUT_FORMAT="${1#--output-format=}"
      shift
      ;;
    *)
      EXTRA_ARGS+=("$1")
      shift
      ;;
  esac
done

if [[ ! "${JOBS}" =~ ^[1-9][0-9]*$ ]]; then
  echo "error: --jobs / KANI_JOBS must be a positive integer (got '${JOBS}')" >&2
  exit 2
fi

cd "${REPO_ROOT}"

echo "==> Kani toolchain:"
cargo kani --version

if [[ "${SEQUENTIAL}" -eq 1 ]]; then
  echo "==> Running Kani proof harnesses sequentially (crates/dispatch-kernels)..."
  if [[ -n "${OUTPUT_FORMAT}" ]]; then
    cargo kani -p dispatch-kernels --output-format "${OUTPUT_FORMAT}" ${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}
  else
    cargo kani -p dispatch-kernels ${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}
  fi
else
  FORMAT="${OUTPUT_FORMAT:-terse}"
  echo "==> Running Kani proof harnesses with -j ${JOBS} (crates/dispatch-kernels)..."
  cargo kani -p dispatch-kernels -j "${JOBS}" --output-format "${FORMAT}" ${EXTRA_ARGS[@]+"${EXTRA_ARGS[@]}"}
fi
