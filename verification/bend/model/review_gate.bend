import Base

# Consolidated pull-request review verdicts (mirrors crates/dispatch-core ReviewVerdict).
type ReviewVerdict is Data:
  Approve{}
  Comment{}
  RequestChanges{}

# A single review verdict bound to a specific PR head SHA and head generation.
# Git commit SHAs are unordered identifiers; head_gen monotonically increments
# on every head update (including force-pushes or reverts to an earlier SHA).
type ReviewRecord is Data:
  ReviewRecord{
    reviewer_id: Nat,
    head_sha: Nat,
    head_gen: Nat,
    verdict: ReviewVerdict
  }

# Pull-request state tracking current head SHA, monotonic head generation,
# and recorded review verdicts.
type PrState is Data:
  PrState{
    current_sha: Nat,
    head_gen: Nat,
    reviews: List<&2, ReviewRecord>
  }

def pr_head_gen(pr: PrState) -> Nat:
  match pr:
    case PrState{_, gen, _}:
      gen

def pr_reviews(pr: PrState) -> List<&2, ReviewRecord>:
  match pr:
    case PrState{_, _, reviews}:
      reviews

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

# True iff record r is an Approve bound to the exact current (head_sha, head_gen).
def is_fresh_approval(r: ReviewRecord, current_sha: Nat, current_gen: Nat) -> Bool:
  match r:
    case ReviewRecord{_, sha, gen, verdict}:
      Bool.and(
        Nat.is_eq(sha, current_sha),
        Bool.and(Nat.is_eq(gen, current_gen), verdict_is_approve(verdict)))

# True iff record r is a RequestChanges bound to the exact current (head_sha, head_gen).
def is_fresh_blocker(r: ReviewRecord, current_sha: Nat, current_gen: Nat) -> Bool:
  match r:
    case ReviewRecord{_, sha, gen, verdict}:
      Bool.and(
        Nat.is_eq(sha, current_sha),
        Bool.and(Nat.is_eq(gen, current_gen), verdict_is_request_changes(verdict)))

# True iff reviews already contain a fresh Approve on (current_sha, current_gen)
# from reviewer_id (used to deduplicate multi-reviewer quorum counts).
def has_fresh_approval_by(
  reviews: List<&2, ReviewRecord>,
  +current_sha: Nat,
  +current_gen: Nat,
  +reviewer_id: Nat
) -> Bool:
  match reviews:
    case Nil{}:
      False{}
    case Con{ReviewRecord{+rid, sha, gen, verdict}, rest}:
      Bool.or(
        Bool.and(
          Nat.is_eq(rid, reviewer_id),
          is_fresh_approval(ReviewRecord{rid, sha, gen, verdict}, current_sha, current_gen)),
        has_fresh_approval_by(rest, current_sha, current_gen, reviewer_id))

def add_if_approval(is_app: Bool, n: Nat) -> Nat:
  match is_app:
    case True{}:
      1n+n
    case False{}:
      n

# Count distinct reviewers with fresh Approve verdicts bound to (current_sha, current_gen).
def count_fresh_approvals(
  reviews: List<&2, ReviewRecord>,
  +current_sha: Nat,
  +current_gen: Nat
) -> Nat:
  match reviews:
    case Nil{}:
      0n
    case Con{ReviewRecord{+rid, +sha, +gen, verdict}, +rest}:
      add_if_approval(
        Bool.and(
          is_fresh_approval(ReviewRecord{rid, sha, gen, verdict}, current_sha, current_gen),
          Bool.not(has_fresh_approval_by(rest, current_sha, current_gen, rid))),
        count_fresh_approvals(rest, current_sha, current_gen))

# True iff any RequestChanges verdict is bound to (current_sha, current_gen).
def has_blocking_review(
  reviews: List<&2, ReviewRecord>,
  +current_sha: Nat,
  +current_gen: Nat
) -> Bool:
  match reviews:
    case Nil{}:
      False{}
    case Con{r, rest}:
      Bool.or(
        is_fresh_blocker(r, current_sha, current_gen),
        has_blocking_review(rest, current_sha, current_gen))

# True iff every recorded review is bound to a SHA different from current_sha
# (pure SHA inequality; does not assume numeric ordering on Git commit hashes).
def all_reviews_stale(reviews: List<&2, ReviewRecord>, +current_sha: Nat) -> Bool:
  match reviews:
    case Nil{}:
      True{}
    case Con{ReviewRecord{_, sha, _, _}, rest}:
      Bool.and(Bool.not(Nat.is_eq(sha, current_sha)), all_reviews_stale(rest, current_sha))

# True iff every recorded review belongs to head generation <= max_gen.
def all_reviews_at_most_gen(reviews: List<&2, ReviewRecord>, +max_gen: Nat) -> Bool:
  match reviews:
    case Nil{}:
      True{}
    case Con{ReviewRecord{_, _, gen, _}, rest}:
      Bool.and(Nat.is_le(gen, max_gen), all_reviews_at_most_gen(rest, max_gen))

# True iff every recorded review in the list comes from the same reviewer_id.
def all_reviews_by_reviewer(reviews: List<&2, ReviewRecord>, +reviewer_id: Nat) -> Bool:
  match reviews:
    case Nil{}:
      True{}
    case Con{ReviewRecord{rid, _, _, _}, rest}:
      Bool.and(Nat.is_eq(rid, reviewer_id), all_reviews_by_reviewer(rest, reviewer_id))

# True iff no review in the list is an Approve (e.g., comments or change requests only).
def no_approvals_present(reviews: List<&2, ReviewRecord>) -> Bool:
  match reviews:
    case Nil{}:
      True{}
    case Con{ReviewRecord{_, _, _, verdict}, rest}:
      Bool.and(Bool.not(verdict_is_approve(verdict)), no_approvals_present(rest))

def prepend_review_if(
  valid_gen: Bool,
  sha: Nat,
  gen: Nat,
  rev: ReviewRecord,
  reviews: List<&2, ReviewRecord>
) -> PrState:
  match valid_gen:
    case True{}:
      PrState{sha, gen, Con{rev, reviews}}
    case False{}:
      PrState{sha, gen, reviews}

# Ingest a review record bound to the head generation captured when the review
# started. Future-generation records (rev.head_gen > pr.head_gen) are rejected,
# while delayed earlier-generation records retain their original rev.head_gen
# rather than being restamped to pr.head_gen.
def record_review(pr: PrState, +rev: ReviewRecord) -> PrState:
  match pr rev:
    case PrState{sha, +gen, reviews} ReviewRecord{_, _, +rgen, _}:
      prepend_review_if(Nat.is_le(rgen, gen), sha, gen, rev, reviews)

# Advance the PR head to a new commit SHA and increment head_gen while
# preserving prior review history (so even a revert/force-push to a previously
# approved SHA cannot reopen the merge gate without fresh review).
def push_new_head(pr: PrState, new_sha: Nat) -> PrState:
  match pr:
    case PrState{_, gen, reviews}:
      PrState{new_sha, 1n+gen, reviews}

# Merge gate evaluation:
#   1. required_approvals must be at least 1 (zero-approval bypass forbidden).
#   2. At least required_approvals distinct reviewers must hold fresh Approve
#      verdicts matching (current_sha, head_gen).
#   3. Zero fresh RequestChanges verdicts may exist on (current_sha, head_gen).
def merge_gate_satisfied(pr: PrState, +required_approvals: Nat) -> Bool:
  match pr:
    case PrState{+sha, +gen, +reviews}:
      Bool.and(
        Nat.is_ge(required_approvals, 1n),
        Bool.and(
          Nat.is_ge(count_fresh_approvals(reviews, sha, gen), required_approvals),
          Bool.not(has_blocking_review(reviews, sha, gen))))
