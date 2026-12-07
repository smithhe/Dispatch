import Base

# Consolidated pull-request review verdicts (mirrors crates/dispatch-core ReviewVerdict).
type ReviewVerdict is Data:
  Approve{}
  Comment{}
  RequestChanges{}

# A single review verdict bound to a specific PR head SHA.
type ReviewRecord is Data:
  ReviewRecord{
    reviewer_id: Nat,
    head_sha: Nat,
    verdict: ReviewVerdict
  }

# Pull-request state tracking current head SHA and recorded review verdicts.
type PrState is Data:
  PrState{
    current_sha: Nat,
    reviews: List<&2, ReviewRecord>
  }

def verdict_is_approve(v: ReviewVerdict) -> Bool:
  match v:
    case Approve{}:
      True{}
    case Comment{}:
      False{}
    case RequestChanges{}:
      False{}

def verdict_is_request_changes(v: ReviewVerdict) -> Bool:
  match v:
    case Approve{}:
      False{}
    case Comment{}:
      False{}
    case RequestChanges{}:
      True{}

# True iff record r is an Approve bound to the exact current head SHA.
def is_fresh_approval(r: ReviewRecord, current_sha: Nat) -> Bool:
  match r:
    case ReviewRecord{_, sha, verdict}:
      Bool.and(Nat.is_eq(sha, current_sha), verdict_is_approve(verdict))

# True iff record r is a RequestChanges bound to the exact current head SHA.
def is_fresh_blocker(r: ReviewRecord, current_sha: Nat) -> Bool:
  match r:
    case ReviewRecord{_, sha, verdict}:
      Bool.and(Nat.is_eq(sha, current_sha), verdict_is_request_changes(verdict))

def add_if_approval(is_app: Bool, n: Nat) -> Nat:
  match is_app:
    case True{}:
      1n+n
    case False{}:
      n

# Count Approve verdicts bound to current_sha.
def count_fresh_approvals(reviews: List<&2, ReviewRecord>, +current_sha: Nat) -> Nat:
  match reviews:
    case Nil{}:
      0n
    case Con{r, rest}:
      add_if_approval(is_fresh_approval(r, current_sha), count_fresh_approvals(rest, current_sha))

# True iff any RequestChanges verdict is bound to current_sha.
def has_blocking_review(reviews: List<&2, ReviewRecord>, +current_sha: Nat) -> Bool:
  match reviews:
    case Nil{}:
      False{}
    case Con{r, rest}:
      Bool.or(is_fresh_blocker(r, current_sha), has_blocking_review(rest, current_sha))

# True iff every recorded review is bound to a SHA different from current_sha.
def all_reviews_stale(reviews: List<&2, ReviewRecord>, +current_sha: Nat) -> Bool:
  match reviews:
    case Nil{}:
      True{}
    case Con{ReviewRecord{_, sha, _}, rest}:
      Bool.and(Bool.not(Nat.is_eq(sha, current_sha)), all_reviews_stale(rest, current_sha))

# True iff every recorded review is strictly older than new_sha (monotonic commit push).
def all_reviews_older_than(reviews: List<&2, ReviewRecord>, +new_sha: Nat) -> Bool:
  match reviews:
    case Nil{}:
      True{}
    case Con{ReviewRecord{_, sha, _}, rest}:
      Bool.and(Nat.is_lt(sha, new_sha), all_reviews_older_than(rest, new_sha))

# True iff no review in the list is an Approve (e.g., comments or change requests only).
def no_approvals_present(reviews: List<&2, ReviewRecord>) -> Bool:
  match reviews:
    case Nil{}:
      True{}
    case Con{ReviewRecord{_, _, verdict}, rest}:
      Bool.and(Bool.not(verdict_is_approve(verdict)), no_approvals_present(rest))

# Advance the PR head to a new commit SHA while preserving prior review history.
def push_new_head(pr: PrState, new_sha: Nat) -> PrState:
  match pr:
    case PrState{_, reviews}:
      PrState{new_sha, reviews}

# Merge gate evaluation:
#   1. required_approvals must be at least 1 (zero-approval bypass forbidden).
#   2. At least required_approvals fresh Approve verdicts must match current_sha.
#   3. Zero fresh RequestChanges verdicts may exist on current_sha.
def merge_gate_satisfied(pr: PrState, +required_approvals: Nat) -> Bool:
  match pr:
    case PrState{+sha, +reviews}:
      Bool.and(
        Nat.is_ge(required_approvals, 1n),
        Bool.and(
          Nat.is_ge(count_fresh_approvals(reviews, sha), required_approvals),
          Bool.not(has_blocking_review(reviews, sha))))
