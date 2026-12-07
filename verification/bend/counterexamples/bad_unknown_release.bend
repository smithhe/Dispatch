import Base
import ../model/outcome_hold.bend as Hold

# Counterexample 2 (MUST FAIL CHECK):
# Attempts to claim UnknownHold releases slot ownership on AttemptAutoReplay.
law bad_unknown_hold_release:
  {Hold.ownership_is_released(
    Hold.record_ownership(
      Hold.step_execution(
        Hold.SlotRecord{Hold.UnknownHold{}, Hold.Held{}, False{}, False{}},
        Hold.AttemptAutoReplay{})))
    == True{} : Bool}

def bad_unknown_hold_release():
  {==}
