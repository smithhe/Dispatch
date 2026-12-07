import Base
import ../model/slot_mutex.bend as Slot

# Counterexample 1 (MUST FAIL CHECK):
# Attempts to claim a second concurrent Hermes run on SharedHost{1n} is Acquired.
law bad_shared_host_overlap:
  {Slot.is_acquired(
    Slot.try_acquire(
      Con{Slot.ActiveSlot{1n, Slot.SharedHost{1n}, 10n}, Nil{}},
      Slot.ActiveSlot{2n, Slot.SharedHost{1n}, 11n}))
    == True{} : Bool}

def bad_shared_host_overlap():
  {==}
