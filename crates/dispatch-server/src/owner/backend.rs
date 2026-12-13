//! Persistence boundary and shared atomic workflow-transition planner for owner workspace endpoints.

use async_trait::async_trait;
use dispatch_core::{
    Agent, AgentId, BlockerState, DecisionCard, GoalId, OrgId, Organization, ProjectId,
    ProjectPolicy, ReviewGate, StopControl, TicketId, TicketKind, TicketStage, TicketWorkflow,
    WorkflowError,
};

use crate::db::{
    ExecutionRunRecord, GoalRecord, PendingQuestionRecord, PersistedStopControls, SavedViewRecord,
    TicketRecord,
};

use super::OwnerError;

/// Validated blocker fields passed into atomic ticket mutations.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidatedBlocker {
    pub reason: String,
    pub owner: String,
    pub next_action: String,
}

/// Workflow/blocker portion of an atomic ticket mutation evaluated against the locked ticket row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TicketWorkflowMutation {
    /// Leave stage and blocker unchanged.
    None,
    /// `PATCH /api/v1/tickets/{ticket_id}` workflow/blocker update semantics.
    Patch {
        stage: Option<TicketStage>,
        blocker: Option<ValidatedBlocker>,
        verified: bool,
        pr_merged: bool,
    },
    /// `POST /api/v1/tickets/{ticket_id}/stage` transition semantics.
    TransitionStage {
        target_stage: Option<TicketStage>,
        blocker: Option<ValidatedBlocker>,
        verified: bool,
        pr_merged: bool,
    },
}

impl TicketWorkflowMutation {
    /// Returns true if this mutation may transition a ticket into `TicketStage::Done` and
    /// therefore requires locking linked `review_gates` inside the same transaction.
    pub const fn targets_done(&self) -> bool {
        match self {
            Self::None => false,
            Self::Patch { stage, .. } => matches!(stage, Some(TicketStage::Done)),
            Self::TransitionStage { target_stage, .. } => {
                matches!(target_stage, Some(TicketStage::Done))
            }
        }
    }
}

/// Atomic ticket update applied inside a single `FOR UPDATE` transaction (PostgreSQL) or write
/// lock guard (`InMemoryOwnerBackend`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TicketMutation {
    pub title: Option<String>,
    pub description: Option<String>,
    /// `None` leaves assignee unchanged; `Some(None)` unassigns; `Some(Some(id))` assigns.
    pub assign_agent: Option<Option<AgentId>>,
    pub workflow: TicketWorkflowMutation,
}

/// Evaluates `mutation` against the authoritative locked `existing` [`TicketWorkflow`] and
/// locked linked `gates`, enforcing:
/// - `TicketWorkflow` canonical transitions and `Done` immutability
/// - Mandatory blocker metadata when entering `Blocked` and `prior_stage` restoration on unblock
/// - All linked pull-request review gates must be `Unlocked` before completing a `Code` ticket
///   (never bypassing a `ChangesRequested` or pending sibling PR)
pub fn resolve_locked_workflow(
    existing: &TicketWorkflow,
    mutation: &TicketWorkflowMutation,
    gates: &[ReviewGate],
) -> Result<TicketWorkflow, OwnerError> {
    match mutation {
        TicketWorkflowMutation::None => Ok(existing.clone()),
        TicketWorkflowMutation::Patch {
            stage,
            blocker,
            verified,
            pr_merged,
        } => match (stage, blocker) {
            (None, None) => Ok(existing.clone()),
            (None, Some(b)) => update_existing_blocker(existing, b),
            (Some(TicketStage::Blocked), Some(b)) if existing.stage() == TicketStage::Blocked => {
                update_existing_blocker(existing, b)
            }
            (Some(target), b) => {
                apply_stage_transition(existing, *target, b.as_ref(), *verified, *pr_merged, gates)
            }
        },
        TicketWorkflowMutation::TransitionStage {
            target_stage,
            blocker,
            verified,
            pr_merged,
        } => {
            if target_stage.is_none() && blocker.is_some() {
                return Err(OwnerError::BadRequest(
                    "blocker metadata may only be supplied when targeting the blocked stage",
                ));
            }
            let resolved_target = match target_stage {
                Some(stage) => *stage,
                None => match existing.blocker() {
                    Some(existing_blocker) => existing_blocker.prior_stage,
                    None => {
                        return Err(OwnerError::BadRequest(
                            "target_stage is required unless unblocking a Blocked ticket",
                        ));
                    }
                },
            };
            apply_stage_transition(
                existing,
                resolved_target,
                blocker.as_ref(),
                *verified,
                *pr_merged,
                gates,
            )
        }
    }
}

fn update_existing_blocker(
    existing: &TicketWorkflow,
    blocker: &ValidatedBlocker,
) -> Result<TicketWorkflow, OwnerError> {
    if existing.stage() != TicketStage::Blocked {
        return Err(OwnerError::BadRequest(
            "blocker metadata can only be updated while ticket is in blocked stage",
        ));
    }
    let prior_stage = existing
        .blocker()
        .map(|b| b.prior_stage)
        .ok_or(OwnerError::Conflict("ticket is not currently blocked"))?;
    let next_blocker = BlockerState {
        reason: blocker.reason.clone(),
        owner: blocker.owner.clone(),
        next_action: blocker.next_action.clone(),
        prior_stage,
    };
    TicketWorkflow::new_blocked_with_kind(next_blocker, existing.kind()).map_err(map_workflow_err)
}

fn apply_stage_transition(
    existing: &TicketWorkflow,
    target: TicketStage,
    blocker: Option<&ValidatedBlocker>,
    verified: bool,
    pr_merged: bool,
    gates: &[ReviewGate],
) -> Result<TicketWorkflow, OwnerError> {
    if target != TicketStage::Blocked && blocker.is_some() {
        return Err(OwnerError::BadRequest(
            "blocker metadata may only be supplied when targeting the blocked stage",
        ));
    }
    if existing.stage() == target {
        if target == TicketStage::Blocked && blocker.is_some() {
            return Err(OwnerError::Conflict(
                "ticket is already blocked; use PATCH to update blocker metadata",
            ));
        }
        return Ok(existing.clone());
    }
    if existing.stage() == TicketStage::Done {
        return Err(OwnerError::Conflict(
            "completed tickets cannot transition out of done",
        ));
    }

    let mut cursor = existing.clone();

    if target == TicketStage::Blocked {
        let input = blocker.ok_or(OwnerError::BadRequest(
            "moving a ticket to blocked requires non-empty blocker reason, owner, and next_action",
        ))?;
        cursor
            .block(
                input.reason.clone(),
                input.owner.clone(),
                input.next_action.clone(),
            )
            .map_err(map_workflow_err)?;
        return Ok(cursor);
    }

    if cursor.stage() == TicketStage::Blocked {
        let restored = cursor.unblock().map_err(map_workflow_err)?;
        if restored == target {
            return Ok(cursor);
        }
    }

    if target == TicketStage::Done {
        match cursor.kind() {
            TicketKind::NonCode => {
                cursor
                    .complete_non_code(verified)
                    .map_err(map_workflow_err)?;
                return Ok(cursor);
            }
            TicketKind::Code => {
                if cursor.stage() != TicketStage::InReview {
                    return Err(OwnerError::Conflict(
                        "code tickets must be in in_review stage before completing",
                    ));
                }
                if !pr_merged || !verified {
                    return Err(OwnerError::Conflict(
                        "code ticket completion requires both pr_merged and verified confirmation",
                    ));
                }
                if gates.is_empty() {
                    return Err(OwnerError::Conflict(
                        "code ticket requires an approved pull request review gate before completion",
                    ));
                }
                // Every linked pull-request review gate must be unlocked on its authoritative head
                // SHA; a single passing PR cannot bypass a sibling PR with changes requested or
                // pending approvals.
                let mut completed_workflow: Option<TicketWorkflow> = None;
                for gate in gates {
                    let mut candidate = cursor.clone();
                    candidate
                        .complete_code_with_gate(
                            gate.pr(),
                            gate.head_sha(),
                            gate.policy(),
                            gate,
                            pr_merged,
                            verified,
                        )
                        .map_err(|_| {
                            OwnerError::Conflict(
                                "all linked pull request review gates must unlock merge before completion",
                            )
                        })?;
                    completed_workflow = Some(candidate);
                }
                return completed_workflow.ok_or(OwnerError::Conflict(
                    "code ticket requires an approved pull request review gate before completion",
                ));
            }
        }
    }

    // Canonical active stages: Backlog (0) <-> Ready (1) <-> InProgress (2) <-> InReview (3).
    const ACTIVE_ORDER: [TicketStage; 4] = [
        TicketStage::Backlog,
        TicketStage::Ready,
        TicketStage::InProgress,
        TicketStage::InReview,
    ];
    let from_idx = ACTIVE_ORDER
        .iter()
        .position(|&s| s == cursor.stage())
        .ok_or(OwnerError::Conflict("invalid stage transition"))?;
    let to_idx = ACTIVE_ORDER
        .iter()
        .position(|&s| s == target)
        .ok_or(OwnerError::Conflict("invalid stage transition"))?;

    if from_idx < to_idx {
        for next_stage in &ACTIVE_ORDER[(from_idx + 1)..=to_idx] {
            cursor
                .transition_to(*next_stage)
                .map_err(map_workflow_err)?;
        }
    } else {
        for next_stage in ACTIVE_ORDER[to_idx..from_idx].iter().rev() {
            cursor
                .transition_to(*next_stage)
                .map_err(map_workflow_err)?;
        }
    }

    Ok(cursor)
}

fn map_workflow_err(err: WorkflowError) -> OwnerError {
    match err {
        WorkflowError::IncompleteBlockerMetadata
        | WorkflowError::BlockedRequiresMetadata
        | WorkflowError::UnexpectedBlockerMetadata => {
            OwnerError::BadRequest("blocker reason, owner, and next_action must not be empty")
        }
        WorkflowError::AlreadyBlocked => OwnerError::Conflict("ticket is already blocked"),
        WorkflowError::CannotBlockDone => OwnerError::Conflict("cannot block a completed ticket"),
        WorkflowError::NotBlocked => OwnerError::Conflict("ticket is not currently blocked"),
        WorkflowError::InvalidPriorStage => OwnerError::Conflict("invalid blocker prior stage"),
        WorkflowError::MustUnblockFirst => {
            OwnerError::Conflict("blocked ticket must be unblocked first")
        }
        WorkflowError::CompletionRequirementsUnmet => {
            OwnerError::Conflict("ticket completion requirements are unmet")
        }
        WorkflowError::InvalidCompletionStage { .. } => {
            OwnerError::Conflict("ticket is not in a valid stage for completion")
        }
        WorkflowError::CodeTicketRequiresPrMerge => {
            OwnerError::Conflict("code ticket completion requires merged PR and verification")
        }
        WorkflowError::NonCodeTicketCannotUseReviewGate => {
            OwnerError::Conflict("non-code ticket cannot use PR review gate")
        }
        WorkflowError::InvalidTransition { .. }
        | WorkflowError::UseCompleteForDone
        | WorkflowError::PullRequestMismatch { .. }
        | WorkflowError::ReviewGate(_) => OwnerError::Conflict("invalid ticket stage transition"),
    }
}

/// Async persistence abstraction backing [`super::OwnerService`], with both in-memory and
/// PostgreSQL/SQLx implementations.
#[async_trait]
pub trait OwnerBackend: Send + Sync {
    async fn list_organizations(&self) -> Result<Vec<Organization>, OwnerError>;

    async fn get_organization(&self, org_id: &OrgId) -> Result<Option<Organization>, OwnerError>;

    async fn list_agents_for_org(&self, org_id: &OrgId) -> Result<Vec<Agent>, OwnerError>;

    async fn get_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<Agent>, OwnerError>;

    async fn list_project_policies_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ProjectPolicy>, OwnerError>;

    async fn list_goals_for_org(&self, org_id: &OrgId) -> Result<Vec<GoalRecord>, OwnerError>;

    async fn get_goal(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
    ) -> Result<Option<GoalRecord>, OwnerError>;

    async fn list_tickets_for_org(&self, org_id: &OrgId) -> Result<Vec<TicketRecord>, OwnerError>;

    async fn get_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<TicketRecord>, OwnerError>;

    async fn list_child_tickets(
        &self,
        org_id: &OrgId,
        parent_ticket_id: &TicketId,
    ) -> Result<Vec<TicketRecord>, OwnerError>;

    async fn create_ticket(&self, ticket: &TicketRecord) -> Result<(), OwnerError>;

    /// Atomically validates and applies metadata, assignee, blocker, and workflow transitions
    /// under a single row/table lock (locking linked `review_gates` when completing `Code`
    /// tickets). Returns `Ok(false)` when `(org_id, ticket_id)` does not exist.
    async fn mutate_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        mutation: &TicketMutation,
    ) -> Result<bool, OwnerError>;

    /// Lists only active/held executions (`running`, `cancelling`, `unknown_hold`) for `org_id`.
    async fn list_active_execution_runs_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ExecutionRunRecord>, OwnerError>;

    async fn list_execution_runs_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<ExecutionRunRecord>, OwnerError>;

    async fn list_stop_controls(&self, org_id: &OrgId)
    -> Result<PersistedStopControls, OwnerError>;

    async fn set_ticket_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        control: &StopControl,
    ) -> Result<u64, OwnerError>;

    async fn list_pending_decision_cards(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<DecisionCard>, OwnerError>;

    async fn list_pending_questions(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<PendingQuestionRecord>, OwnerError>;

    async fn list_questions_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<PendingQuestionRecord>, OwnerError>;

    async fn list_review_gates_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<ReviewGate>, OwnerError>;

    async fn list_saved_views_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<SavedViewRecord>, OwnerError>;

    async fn create_saved_view(&self, view: &SavedViewRecord) -> Result<(), OwnerError>;

    async fn delete_saved_view(&self, org_id: &OrgId, view_id: &str) -> Result<bool, OwnerError>;

    async fn get_project_policy(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectPolicy>, OwnerError>;
}
