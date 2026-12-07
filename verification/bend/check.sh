#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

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

RUN_VERDICT=0
if [[ "${1:-}" == "--verdict" ]]; then
  RUN_VERDICT=1
fi

echo "==> Bend toolchain: $("$BEND_BIN" version)"

echo "==> Checking all 33 invariant laws via PROOF.bend (--check-only)"
proof_out="$("$BEND_BIN" "$SCRIPT_DIR/PROOF.bend" --check-only 2>&1)"
echo "$proof_out"
if ! grep -q "^ALL PROOFS CHECK$" <<<"$proof_out"; then
  echo "error: expected ALL PROOFS CHECK from PROOF.bend" >&2
  exit 1
fi

echo "==> Confirming LAWS.bend contains open claims without PROOF.bend"
set +e
laws_out="$("$BEND_BIN" "$SCRIPT_DIR/LAWS.bend" --check-only 2>&1)"
laws_rc=$?
set -e
if [[ "$laws_rc" -eq 0 ]] || ! grep -q "^SOME PROOFS FAIL$" <<<"$laws_out"; then
  echo "error: expected LAWS.bend alone to report open claims, got rc=$laws_rc" >&2
  echo "$laws_out" >&2
  exit 1
fi
echo "    OK (LAWS.bend reports open claims as expected)"

echo "==> Confirming negative counterexamples are rejected"
for file in "$SCRIPT_DIR"/counterexamples/*.bend; do
  name="$(basename "$file")"
  set +e
  ce_out="$("$BEND_BIN" "$file" --check-only 2>&1)"
  ce_rc=$?
  set -e
  if [[ "$ce_rc" -eq 0 ]] || ! grep -q "^SOME PROOFS FAIL$" <<<"$ce_out"; then
    echo "error: counterexample $name unexpectedly passed check (rc=$ce_rc)" >&2
    echo "$ce_out" >&2
    exit 1
  fi
  echo "    REJECTED (as expected): $name"
done

if [[ "$RUN_VERDICT" -eq 1 ]]; then
  echo "==> Running Lean-proven BendTT kernel cross-check (--verdict)"
  "$BEND_BIN" "$SCRIPT_DIR/PROOF.bend" --verdict
fi

echo "==> All Bend 2 invariant checks passed."
