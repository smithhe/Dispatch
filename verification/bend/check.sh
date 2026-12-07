#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

usage() {
  cat <<'EOF'
Usage: ./verification/bend/check.sh [--verdict] [-h|--help]

Options:
  --verdict   Also cross-check PROOF.bend with the Lean-proven BendTT kernel
              (requires Lean v4.34.0 in PATH or $BENDTT set to a built kernel).
  -h, --help  Show this help message and exit.
EOF
}

RUN_VERDICT=0
while [[ $# -gt 0 ]]; do
  case "$1" in
    --verdict)
      RUN_VERDICT=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "error: unknown argument: $1" >&2
      usage >&2
      exit 2
      ;;
  esac
done

BEND_BIN="${BEND_BIN:-}"
if [[ -z "$BEND_BIN" ]]; then
  if command -v bend >/dev/null 2>&1; then
    BEND_BIN="$(command -v bend)"
  elif [[ -x "${HOME}/.bend/bin/bend" ]]; then
    BEND_BIN="${HOME}/.bend/bin/bend"
  else
    echo "error: Bend 2 binary not found. Install in user-space with:" >&2
    echo "  curl -fsSL https://bend-lang.com/install.sh | sh" >&2
    exit 1
  fi
fi

export BEND_NO_TELEMETRY=1

expected_laws="$(awk '/^law / { c++ } END { print c + 0 }' "$SCRIPT_DIR/LAWS.bend")"
if [[ "$expected_laws" -eq 0 ]]; then
  echo "error: no laws found in LAWS.bend" >&2
  exit 1
fi

echo "==> Bend toolchain: $("$BEND_BIN" version)"

echo "==> Checking all ${expected_laws} invariant laws via PROOF.bend (--check-only)"
set +e
proof_out="$("$BEND_BIN" "$SCRIPT_DIR/PROOF.bend" --check-only 2>&1)"
proof_rc=$?
set -e
echo "$proof_out"
if [[ "$proof_rc" -ne 0 ]] || ! grep -q "^ALL PROOFS CHECK$" <<<"$proof_out"; then
  echo "error: PROOF.bend failed verification (rc=$proof_rc)" >&2
  exit 1
fi

echo "==> Confirming LAWS.bend contains all ${expected_laws} open claims without PROOF.bend"
set +e
laws_out="$("$BEND_BIN" "$SCRIPT_DIR/LAWS.bend" --check-only 2>&1)"
laws_rc=$?
set -e
if [[ "$laws_rc" -eq 0 ]] \
  || ! grep -q "^SOME PROOFS FAIL$" <<<"$laws_out" \
  || ! grep -Eq "^Error: ${expected_laws} TODOs found\.$" <<<"$laws_out"; then
  echo "error: expected LAWS.bend alone to report ${expected_laws} open TODO claims, got rc=$laws_rc" >&2
  echo "$laws_out" >&2
  exit 1
fi
echo "    OK ($(grep -E "^Error: ${expected_laws} TODOs found\.$" <<<"$laws_out"))"

echo "==> Confirming negative counterexamples are rejected for the intended false claims"
for file in "$SCRIPT_DIR"/counterexamples/*.bend; do
  name="$(basename "$file")"
  law_name="$(sed -nE 's/^law ([A-Za-z0-9_]+):$/\1/p' "$file" | head -n 1)"
  if [[ -z "$law_name" ]]; then
    echo "error: could not extract law name from $name" >&2
    exit 1
  fi
  set +e
  ce_out="$("$BEND_BIN" "$file" --check-only 2>&1)"
  ce_rc=$?
  set -e
  if [[ "$ce_rc" -eq 0 ]] \
    || ! grep -q "^SOME PROOFS FAIL$" <<<"$ce_out" \
    || ! grep -q "^- expected : False{}$" <<<"$ce_out" \
    || ! grep -q "^- observed : True{}$" <<<"$ce_out" \
    || ! grep -q "^Location: ${law_name}$" <<<"$ce_out"; then
    echo "error: counterexample $name did not fail with the expected mismatch for law $law_name (rc=$ce_rc)" >&2
    echo "$ce_out" >&2
    exit 1
  fi
  echo "    REJECTED (as expected): $name ($law_name)"
done

if [[ "$RUN_VERDICT" -eq 1 ]]; then
  echo "==> Running Lean-proven BendTT kernel cross-check (--verdict)"
  "$BEND_BIN" "$SCRIPT_DIR/PROOF.bend" --verdict
fi

echo "==> All Bend 2 invariant checks passed."
