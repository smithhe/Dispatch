#!/usr/bin/env bash
set -euo pipefail

if [[ -n ${VERUS_BIN:-} && $VERUS_BIN == */* && $VERUS_BIN != /* ]]; then
  VERUS_BIN="${PWD%/}/$VERUS_BIN"
fi

cd "$(dirname "${BASH_SOURCE[0]}")/../.."

version=0.2026.12.27.fb52791
sha256=5ba9497f2f90cf652b3aced4b5cb259cac6345b69f47c4c704c6a8702e78ac75
minimum=4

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
    curl --proto '=https' --tlsv1.2 -fsSL --retry 3 "$url/verus-$version-x86-linux.zip" -o "$staging/verus.zip"
    echo "$sha256  $staging/verus.zip" | sha256sum --check -
    unzip -q "$staging/verus.zip" -d "$staging"
    if [[ -e "$cache/$version" && ! -x "$VERUS_BIN" ]]; then
      rm -rf -- "${cache:?}/$version"
    fi
    if ! mv -T "$staging/verus-x86-linux" "$cache/$version" 2>/dev/null; then
      [[ -x "$VERUS_BIN" ]]
    fi
  fi
fi

# Fail closed if negated or runtime verus_keep_ghost cfgs appear in dispatch-kernels.
if ! find -L crates/dispatch-kernels/src -type f -exec awk '
  BEGIN { prev = ""; buf = ""; bad = 0 }
  function check(name, text) {
    if (text ~ /(^|[^A-Za-z0-9_])(not[ \t\r\n]*\(|cfg![ \t\r\n]*[([{])[^]});#]*verus_keep_ghost/) {
      print "Disallowed negated or runtime verus_keep_ghost cfg in " name > "/dev/stderr"
      bad = 1
    }
  }
  FNR == 1 {
    if (prev != "") check(prev, buf)
    prev = FILENAME
    buf = ""
  }
  { buf = buf "\n" $0 }
  END {
    if (prev != "") check(prev, buf)
    exit bad
  }
' {} +; then
  exit 1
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
