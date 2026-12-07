import Base
import ../model/review_gate.bend as Gate

# Counterexample 4 (MUST FAIL CHECK):
# Attempts to claim an Approve verdict bound to stale SHA 10n satisfies the
# merge gate after the PR advances to head SHA 11n.
law bad_stale_sha_approval:
  {Gate.merge_gate_satisfied(
    Gate.push_new_head(
      Gate.PrState{10n, Con{Gate.ReviewRecord{1n, 10n, Gate.Approve{}}, Nil{}}},
      11n),
    1n)
    == True{} : Bool}

def bad_stale_sha_approval():
  {==}
