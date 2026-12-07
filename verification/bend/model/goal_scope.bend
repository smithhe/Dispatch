import Base

# Membership test for capability IDs (repositories, environments, action types).
def nat_mem(+x: Nat, xs: List<&2, Nat>) -> Bool:
  match xs:
    case Nil{}:
      False{}
    case Con{h, t}:
      Bool.or(Nat.is_eq(x, h), nat_mem(x, t))

# Subset test: every capability ID in sub appears in sup.
def nat_subset(sub: List<&2, Nat>, +sup: List<&2, Nat>) -> Bool:
  match sub:
    case Nil{}:
      True{}
    case Con{h, t}:
      Bool.and(nat_mem(h, sup), nat_subset(t, sup))

def cons_if_nat(keep: Bool, h: Nat, t: List<&2, Nat>) -> List<&2, Nat>:
  match keep:
    case True{}:
      Con{h, t}
    case False{}:
      t

# Scope clamping: keeps only capability IDs permitted by sup.
def nat_intersect(req: List<&2, Nat>, +sup: List<&2, Nat>) -> List<&2, Nat>:
  match req:
    case Nil{}:
      Nil{}
    case Con{+h, t}:
      cons_if_nat(nat_mem(h, sup), h, nat_intersect(t, sup))

# Execution authorization scope across repositories, environments, and actions.
type Scope is Data:
  Scope{
    repos: List<&2, Nat>,
    envs: List<&2, Nat>,
    actions: List<&2, Nat>
  }

# Returns True iff child's scope does not exceed parent's scope along any axis.
def scope_within(child: Scope, parent: Scope) -> Bool:
  match child parent:
    case Scope{cr, ce, ca} Scope{pr, pe, pa}:
      Bool.and(nat_subset(cr, pr),
        Bool.and(nat_subset(ce, pe), nat_subset(ca, pa)))

# Strict decomposition: admits req only if it stays within parent's scope.
def decompose_scope(parent: Scope, +req: Scope) -> Maybe<&2, Scope>:
  Bool.pick(Maybe<&2, Scope>, scope_within(req, parent),
    Some{req},
    None{})

# Clamping decomposition: intersects each axis with parent so scope can only narrow.
def clamp_scope(parent: Scope, req: Scope) -> Scope:
  match parent req:
    case Scope{pr, pe, pa} Scope{rr, re, ra}:
      Scope{
        nat_intersect(rr, pr),
        nat_intersect(re, pe),
        nat_intersect(ra, pa)
      }

# Lifecycle status of a Goal.
type GoalStatus is Data:
  Active{}
  Stopped{}

type Goal is Data:
  Goal{status: GoalStatus, scope: Scope}

type ChildTask is Data:
  ChildTask{task_id: Nat, scope: Scope}

# Operator `Stop Goal` transition.
def stop_goal(g: Goal) -> Goal:
  match g:
    case Goal{_, scope}:
      Goal{Stopped{}, scope}

# Returns True iff a child/subtask dispatch is allowed under goal g.
# A stopped goal blocks every child dispatch unconditionally.
def can_dispatch_child(g: Goal, child: ChildTask) -> Bool:
  match g child:
    case Goal{Stopped{}, _} _:
      False{}
    case Goal{Active{}, parent_scope} ChildTask{_, child_scope}:
      scope_within(child_scope, parent_scope)

def add_if_dispatch(allowed: Bool, n: Nat) -> Nat:
  match allowed:
    case True{}:
      1n+n
    case False{}:
      n

# Count how many queued child tasks can start under goal g.
def count_started_dispatches(+g: Goal, tasks: List<&2, ChildTask>) -> Nat:
  match tasks:
    case Nil{}:
      0n
    case Con{task, rest}:
      add_if_dispatch(can_dispatch_child(g, task), count_started_dispatches(g, rest))
