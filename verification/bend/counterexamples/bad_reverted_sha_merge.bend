import Base
import ../model/review_gate.bend as Gate

# Counterexample 4c (MUST FAIL CHECK):
# Attempts to claim an Approve verdict bound to (SHA 10n, gen 1n) reopens the
# merge gate after pushing SHA 11n (gen 2n) and reverting back to SHA 10n (gen 3n).
law bad_reverted_sha_approval:
  {Gate.merge_gate_satisfied(
    Gate.push_new_head(
      Gate.push_new_head(
        Gate.PrState{10n, 1n, Con{Gate.ReviewRecord{1n, 10n, 1n, Gate.Approve{}}, Nil{}}},
        11n),
      10n),
    1n)
    == True{} : Bool}

def bad_reverted_sha_approval():
  {==}
