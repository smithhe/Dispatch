import Base
import ../model/review_gate.bend as Gate

# Counterexample 4a (MUST FAIL CHECK):
# Attempts to claim an Approve verdict bound to (SHA 10n, gen 1n) satisfies the
# merge gate after pushing SHA 11n (gen 2n) or reverting back to SHA 10n (gen 3n).
law bad_stale_sha_approval:
  {Gate.merge_gate_satisfied(
    Gate.push_new_head(
      Gate.PrState{10n, 1n, Con{Gate.ReviewRecord{1n, 10n, 1n, Gate.Approve{}}, Nil{}}},
      11n),
    1n)
    == True{} : Bool}

def bad_stale_sha_approval():
  {==}
