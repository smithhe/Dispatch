#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")/../.."

version=0.2026.12.27.fb52791
sha256=5ba9497f2f90cf652b3aced4b5cb259cac6345b69f47c4c704c6a8702e78ac75
minimum=24

if [[ ${1:-} == --version ]]; then
  echo "$version"
  exit 0
fi

if [[ -z ${VERUS_BIN:-} ]]; then
  if [[ $(uname -sm) != "Linux x86_64" ]]; then
    echo "Automatic installation requires Linux x86_64. Set VERUS_BIN for other platforms." >&2
    exit 1
  fi
  cache=${VERUS_CACHE_DIR:-${XDG_CACHE_HOME:-$HOME/.cache}/dispatch/verus}
  VERUS_BIN="$cache/$version/verus"
  if [[ ! -x $VERUS_BIN ]]; then
    mkdir -p "$cache"
    staging=$(mktemp -d "$cache/.download.XXXXXXXX")
    trap 'rm -rf -- "$staging"' EXIT
    url="https://github.com/verus-lang/verus/releases/download/release/$version"
    curl -fsSL --retry 3 "$url/verus-$version-x86-linux.zip" -o "$staging/verus.zip"
    echo "$sha256  $staging/verus.zip" | sha256sum --check -
    unzip -q "$staging/verus.zip" -d "$staging"
    mv -T "$staging/verus-x86-linux" "$cache/$version"
  fi
fi

# --no-cheating disallows module filters. Only ReviewGate opts in to verification.
# --time-expanded includes the outcome of each function checked by the solver.
"$VERUS_BIN" --edition=2024 --crate-name dispatch_kernels --crate-type=lib \
  -F unsafe-code --no-cheating --output-json --time-expanded crates/dispatch-kernels/src/lib.rs |
  jq -ers --arg version "$version" --argjson minimum "$minimum" '
    if length != 1 then error("expected one Verus report") else .[0] end
    | ."verification-results" as $result
    | ["domain::review_gate::advance_head_kernel", "domain::review_gate::targeted_active_head_kernel",
       "domain::review_gate::reviewer_standing_core", "domain::review_gate::reviewer_standing_kernel"] as $required
    | [."times-ms".smt."smt-run-module-times"[]?."function-breakdown"[]?
       | select(.success == true) | ."def-path"] as $checked
    | if .verus.version != $version then error("expected Verus " + $version)
      elif $result.success != true or $result.errors != 0 or
           ($result.verified | type) != "number" or $result.verified < $minimum then
        error("expected at least \($minimum) verified and zero errors, got \($result)")
      elif ($required - $checked) != [] then
        error("missing successful proofs for \($required - $checked)")
      else "Verus \($version) verified \($result.verified) checks with \($result.errors) errors"
      end'
