# Verus proofs for ReviewGate

Run `./verification/verus/check.sh` from the repository root. On Linux x86_64,
install Rust 1.100.1 with rustup and have Bash, curl, sha256sum, unzip and jq
on PATH. The runner downloads Verus `release/0.2026.12.27.fb52791`, checks the
archive SHA-256 before extraction and reuses the bundle under
`${XDG_CACHE_HOME:-$HOME/.cache}/dispatch/verus`. Set `VERUS_CACHE_DIR` to
move the cache or `VERUS_BIN` to use a trusted installation of the same release.

The runner invokes Verus on the [kernel crate](../../crates/dispatch-kernels/src/lib.rs)
with `-F unsafe-code --no-cheating --output-json --time-expanded`. This release disallows module
filters with `--no-cheating`, so only [ReviewGate](../../crates/dispatch-kernels/src/domain/review_gate.rs)
opts in through `verus_keep_ghost` annotations. Cargo and Kani omit them.
Before invoking Verus, the runner fails closed if `not(verus_keep_ghost)` or
`cfg!(verus_keep_ghost)` appears in `crates/dispatch-kernels/src/`. The report
must show entire-crate verification with no compiler or VIR errors, success for
all four specified functions, zero verification errors, and at least 4 verified
checks.

## What the proofs cover

The proofs cover the four specified head-transition and reviewer-standing
functions over arbitrary slice lengths, ordering, and full `i64` generations
and sequence numbers, with no loop-unrolling bound. They require reviewer and
SHA comparisons to obey their Verus `PartialEq` specifications; in production,
`GitCommitSha(String)` satisfies this string-equality assumption via derived
equality on `String` (and reviewer identities compare as `&str`).

- `advance_head_kernel` preserves the generation for an unchanged SHA. A
  changed SHA advances exactly once or returns overflow at `i64::MAX`.
- `targeted_active_head_kernel` returns true exactly when the generation is
  in range and the review SHA matches the SHA recorded there.
- `reviewer_standing_core` and `reviewer_standing_kernel` give the author no
  standing. For each other reviewer, outstanding objections clear if and
  only if a single undismissed approval targets the recorded head at its
  generation, meets or exceeds every outstanding objection's generation
  and strictly follows every outstanding objection and dismissal by sequence.
  Any dismissal suppresses earlier or equal approvals by that reviewer.
  A current approval must match both head SHA and generation, so an old
  approval stays stale when a SHA recurs. If only stale approvals qualify,
  the public kernel returns the highest-sequence one, breaking ties in
  favor of the last slice position.

[The Kani harnesses](../kani/README.md) exercise bounded end-to-end traces,
including review admission, dismissal, deduplication, quorum and block flags.
Those aggregate counters and their saturating arithmetic are outside the
Verus proofs. [The proptest oracle](../../crates/dispatch-core/tests/proptest_invariants.rs)
checks longer randomized traces through the public API, including head
reverts, out-of-order submissions and serialization round trips.
