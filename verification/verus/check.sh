#!/usr/bin/env bash
set -euo pipefail

if [[ -n ${VERUS_BIN:-} && $VERUS_BIN == */* && $VERUS_BIN != /* ]]; then
  VERUS_BIN="${PWD%/}/$VERUS_BIN"
fi

if [[ -n ${VERUS_CACHE_DIR:-} && $VERUS_CACHE_DIR != /* ]]; then
  VERUS_CACHE_DIR="${PWD%/}/$VERUS_CACHE_DIR"
fi

cd "$(dirname "${BASH_SOURCE[0]}")/../.."

version=0.2026.12.27.fb52791
sha256=5ba9497f2f90cf652b3aced4b5cb259cac6345b69f47c4c704c6a8702e78ac75
minimum=4

if [[ $# -gt 1 ]]; then
  echo "Usage: $0 [--version | --cache-key]" >&2
  exit 2
fi

case ${1:-} in
  --version)
    printf '%s\n' "$version"
    exit 0
    ;;
  --cache-key)
    printf '%s-%s\n' "$version" "$sha256"
    exit 0
    ;;
  "")
    ;;
  *)
    echo "Usage: $0 [--version | --cache-key]" >&2
    exit 2
    ;;
esac

# Fail closed if verus_keep_ghost_body or any non-allowlisted verus_keep_ghost
# token sequence appears in dispatch-kernels. Test the guard itself first. -B keeps
# its bytecode out of the source tree.
python3 -B verification/verus/test_check_cfg_guard.py
python3 verification/verus/check_cfg_guard.py crates/dispatch-kernels/src

if [[ -z ${VERUS_BIN:-} ]]; then
  if [[ $(uname -sm) != "Linux x86_64" ]]; then
    echo "Automatic installation requires Linux x86_64. Set VERUS_BIN for other platforms." >&2
    exit 1
  fi
  cache=${VERUS_CACHE_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/dispatch/verus}
  archive="$cache/verus-$version-x86-linux.zip"
  mkdir -p "$cache"
  staging=$(mktemp -d "$cache/.staging.XXXXXXXX")
  trap 'rm -rf -- "$staging"' EXIT

  if [[ -L $archive || ( -e $archive && ! -f $archive ) ]]; then
    echo "Refusing non-regular cached archive path: $archive" >&2
    exit 1
  fi

  if [[ ! -f $archive ]]; then
    url="https://github.com/verus-lang/verus/releases/download/release/$version"
    curl --proto '=https' --tlsv1.2 -fsSL --retry 3 \
      "$url/verus-$version-x86-linux.zip" -o "$staging/verus.zip"
  else
    cp --no-dereference -- "$archive" "$staging/verus.zip"
  fi

  if [[ -L $staging/verus.zip || ! -f $staging/verus.zip ]] ||
    ! printf '%s  %s\n' "$sha256" "$staging/verus.zip" | sha256sum --check --status; then
    echo "SHA-256 verification failed for staged Verus archive" >&2
    exit 1
  fi

  # Publish a separate copy atomically so cache writes cannot change the verified bytes.
  if [[ ! -e $archive ]]; then
    cp -- "$staging/verus.zip" "$staging/cache.zip"
    mv -nT -- "$staging/cache.zip" "$archive"
  fi

  unzip -q "$staging/verus.zip" -d "$staging"
  VERUS_BIN="$staging/verus-x86-linux/verus"
fi

# --no-cheating disallows module filters. Only ReviewGate opts in to verification.
# --time-expanded includes the outcome of each function checked by the solver.
verus_rc=0
report=$("$VERUS_BIN" --edition=2024 --crate-name dispatch_kernels --crate-type=lib \
  -F unsafe-code --no-cheating --output-json --time-expanded crates/dispatch-kernels/src/lib.rs) || verus_rc=$?
if [[ $verus_rc -ne 0 ]]; then
  [[ -n $report ]] && printf '%s\n' "$report" >&2
  exit "$verus_rc"
fi

jq -ers --arg version "$version" --argjson minimum "$minimum" '
  if length != 1 then error("expected one Verus report") else .[0] end
  | ."verification-results" as $result
  | ["domain::review_gate::advance_head_kernel", "domain::review_gate::targeted_active_head_kernel",
     "domain::review_gate::reviewer_standing_core", "domain::review_gate::reviewer_standing_kernel"] as $required
  | [."times-ms".smt."smt-run-module-times"[]?."function-breakdown"[]?
     | select(.success == true) | ."def-path"] as $checked
  | if .verus.version != $version then error("expected Verus " + $version)
    elif $result.success != true or
         $result."encountered-error" != false or
         $result."encountered-vir-error" != false or
         $result."is-verifying-entire-crate" != true or
         $result.errors != 0 or
         ($result.verified | type) != "number" or
         $result.verified < $minimum then
      error("expected entire-crate Verus success with at least \($minimum) verified and zero errors, got \($result)")
    elif ($required - $checked) != [] then
      error("missing successful proofs for \($required - $checked)")
    else "Verus \($version) verified \($result.verified) checks with \($result.errors) errors"
    end' <<< "$report"
