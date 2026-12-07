import Base
import ../model/review_gate.bend as Gate

# Counterexample 4b (MUST FAIL CHECK):
# Attempts to claim two Approve verdicts from the same reviewer (reviewer_id 1n)
# on the same (head_sha, head_gen) satisfy a 2-reviewer merge quorum.
law bad_duplicate_reviewer_quorum:
  {Gate.merge_gate_satisfied(
    Gate.PrState{
      10n,
      1n,
      Con{Gate.ReviewRecord{1n, 10n, 1n, Gate.Approve{}},
        Con{Gate.ReviewRecord{1n, 10n, 1n, Gate.Approve{}}, Nil{}}}},
    2n)
    == True{} : Bool}

def bad_duplicate_reviewer_quorum():
  {==}
