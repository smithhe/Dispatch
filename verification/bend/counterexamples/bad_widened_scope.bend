import Base
import ../model/goal_scope.bend as GoalScope

# Counterexample 3b (MUST FAIL CHECK):
# Attempts to claim a child task requesting an unauthorized repository
# (3n not in parent's [1n, 2n]) can dispatch under an active goal.
law bad_widened_repo_dispatch:
  {GoalScope.can_dispatch_child(
    GoalScope.Goal{
      GoalScope.Active{},
      GoalScope.Scope{[1n, 2n], [10n], [100n]}},
    GoalScope.ChildTask{
      1n,
      GoalScope.Scope{[1n, 3n], [10n], [100n]}})
    == True{} : Bool}

def bad_widened_repo_dispatch():
  {==}
