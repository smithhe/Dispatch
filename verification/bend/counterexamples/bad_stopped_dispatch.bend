import Base
import ../model/goal_scope.bend as GoalScope

# Counterexample 3a (MUST FAIL CHECK):
# Attempts to claim a child task can dispatch after `Stop Goal` even when its
# requested scope would otherwise fit inside the parent goal's scope.
law bad_stopped_goal_dispatch:
  {GoalScope.can_dispatch_child(
    GoalScope.stop_goal(
      GoalScope.Goal{
        GoalScope.Active{},
        GoalScope.Scope{[1n, 2n], [10n], [100n]}}),
    GoalScope.ChildTask{
      1n,
      GoalScope.Scope{[1n], [10n], [100n]}})
    == True{} : Bool}

def bad_stopped_goal_dispatch():
  {==}
