//! Persistence boundary and shared atomic workflow-transition planner for owner workspace endpoints.

use std::collections::{BTreeSet, HashMap};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use dispatch_core::{
    ActionType, Agent, AgentId, AgentStatus, BlockerState, ChatAutonomyMode, ChatMessageId,
    ChatMessageRole, ChatMessageStatus, ChatScopeKind, ChatSessionId, ChatSessionStatus,
    ChatTurnId, ChatTurnMode, ChatTurnStatus, CommsMessageSenderKind, CommsRoomKind,
    CommsRoomStatus, CommsTurnStatus, DecisionCard, DecisionCardId, DecisionCardKind,
    DecisionError, DecisionResolution, ExecutionGuardrails, ExecutionId, HostId,
    MAX_COMMS_ROOM_TURN_LIMIT, OrgId, Organization, PolicyScope, Product, ProductId, ProductPolicy,
    ProductStatus, ProjectGuardrails, ProjectId, ProjectScope, RepoIdentifier, ReviewGate, RoomId,
    RoomMessageId, RoomTurnId, RuntimeKind, StopControl, TargetEnvironment, Team, TeamId,
    TerminalOutcome, TicketId, TicketKind, TicketStage, TicketWorkflow, WorkflowError,
};
use serde_json::{Value, json};

use crate::db::{
    ArtifactReference, ExecutionRunRecord, LinearTeamStatusMapping, PendingQuestionRecord,
    PersistedStopControls, ProductRecord, ProjectRecord, RoutineRecord, SavedViewRecord,
    TicketRecord,
};

use super::OwnerError;
use super::types::InboxResolutionAction;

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

    async fn list_products_for_org(&self, org_id: &OrgId)
    -> Result<Vec<ProductRecord>, OwnerError>;

    async fn get_product(
        &self,
        org_id: &OrgId,
        product_id: &ProductId,
    ) -> Result<Option<ProductRecord>, OwnerError>;

    async fn create_product_with_policy(
        &self,
        product: &Product,
        policy: &ProductPolicy,
        auto_merge_repos: &[String],
    ) -> Result<ProductRecord, OwnerError>;

    async fn mutate_product(
        &self,
        org_id: &OrgId,
        product_id: &ProductId,
        mutation: &ProductMutation,
    ) -> Result<Option<ProductRecord>, OwnerError>;

    async fn list_product_policies_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ProductPolicy>, OwnerError>;

    async fn list_projects_for_org(&self, org_id: &OrgId)
    -> Result<Vec<ProjectRecord>, OwnerError>;

    async fn get_project(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectRecord>, OwnerError>;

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

    async fn clear_ticket_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<bool, OwnerError>;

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

    async fn get_product_policy(
        &self,
        org_id: &OrgId,
        product_id: &ProductId,
    ) -> Result<Option<ProductPolicy>, OwnerError>;

    async fn list_teams_for_org(&self, org_id: &OrgId) -> Result<Vec<Team>, OwnerError>;

    async fn mutate_team(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        mutation: &TeamMutation,
    ) -> Result<Option<Team>, OwnerError>;

    async fn list_agent_metadata_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<HashMap<AgentId, AgentMetadata>, OwnerError>;

    async fn create_agent(
        &self,
        agent: &Agent,
        model: Option<&str>,
        profile: Option<&str>,
    ) -> Result<(), OwnerError>;

    async fn mutate_agent_config(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        mutation: &AgentConfigMutation,
    ) -> Result<bool, OwnerError>;

    async fn list_decision_cards_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<DecisionCardRecord>, OwnerError>;

    /// Lists still-`Pending` Decision Inbox cards in `org_id` linked to a specific mid-turn
    /// comms approval (`inbox_metadata.comms_approval == true`, `comms_room_id == room_id`,
    /// `comms_turn_id == turn_id`).
    async fn list_pending_comms_approval_cards_for_turn(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: &RoomTurnId,
    ) -> Result<Vec<DecisionCardRecord>, OwnerError>;

    async fn get_decision_card_record(
        &self,
        org_id: &OrgId,
        card_id: &DecisionCardId,
    ) -> Result<Option<DecisionCardRecord>, OwnerError>;

    async fn create_decision_card_with_metadata(
        &self,
        card: &DecisionCard,
        inbox_metadata: &Value,
    ) -> Result<(), OwnerError>;

    async fn resolve_decision_card_atomic(
        &self,
        org_id: &OrgId,
        card_id: &DecisionCardId,
        input: &ResolveDecisionCardInput,
    ) -> Result<ResolveDecisionCardOutcome, OwnerError>;

    async fn list_artifacts_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ArtifactReference>, OwnerError>;

    async fn list_project_scopes_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<HashMap<ProjectId, ProjectScope>, OwnerError>;

    async fn list_project_guardrails_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<HashMap<ProjectId, ProjectGuardrails>, OwnerError>;

    async fn create_project_with_scope(
        &self,
        project: &ProjectRecord,
        scope: Option<&ProjectScope>,
        guardrails: Option<ProjectGuardrails>,
    ) -> Result<(), OwnerError>;

    async fn set_project_stop(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
        control: &StopControl,
    ) -> Result<u64, OwnerError>;

    async fn clear_project_stop(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<bool, OwnerError>;

    async fn list_routines_for_org(&self, org_id: &OrgId)
    -> Result<Vec<RoutineRecord>, OwnerError>;

    async fn get_routine(
        &self,
        org_id: &OrgId,
        routine_id: &str,
    ) -> Result<Option<RoutineRecord>, OwnerError>;

    async fn create_routine(&self, routine: &RoutineRecord) -> Result<(), OwnerError>;

    async fn mutate_routine(
        &self,
        org_id: &OrgId,
        routine_id: &str,
        mutation: &RoutineMutation,
    ) -> Result<bool, OwnerError>;

    async fn list_product_auto_merge_repos(
        &self,
        org_id: &OrgId,
    ) -> Result<HashMap<ProductId, Vec<String>>, OwnerError>;

    async fn mutate_product_policy(
        &self,
        org_id: &OrgId,
        product_id: &ProductId,
        mutation: &ProductPolicyMutation,
    ) -> Result<Option<(ProductPolicy, Vec<String>)>, OwnerError>;

    async fn list_linear_mappings_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<LinearTeamStatusMapping>, OwnerError>;

    async fn replace_linear_mappings_for_team(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        mappings: &[LinearTeamStatusMapping],
    ) -> Result<(), OwnerError>;

    async fn list_chat_sessions_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<AgentChatSessionRecord>, OwnerError>;

    async fn get_chat_session(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<Option<AgentChatSessionRecord>, OwnerError>;

    async fn list_chat_messages_for_session(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<Vec<AgentChatMessageRecord>, OwnerError>;

    /// Lists the newest `limit` messages strictly before `before_seq` (chronologically ordered `seq ASC`),
    /// returning `(messages, has_more)`.
    async fn list_chat_messages_page(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        limit: usize,
        before_seq: Option<i64>,
    ) -> Result<(Vec<AgentChatMessageRecord>, bool), OwnerError>;

    async fn create_chat_session(
        &self,
        input: &NewChatSessionInput,
    ) -> Result<AgentChatSessionRecord, OwnerError>;

    async fn mutate_chat_session(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        mutation: &ChatSessionMutation,
    ) -> Result<Option<AgentChatSessionRecord>, OwnerError>;

    async fn append_owner_chat_message(
        &self,
        input: &AppendChatMessageInput,
    ) -> Result<(AgentChatSessionRecord, AgentChatMessageRecord), OwnerError>;

    async fn append_agent_chat_reply(
        &self,
        input: &AppendChatMessageInput,
    ) -> Result<(AgentChatSessionRecord, AgentChatMessageRecord), OwnerError>;

    async fn enqueue_chat_turn(
        &self,
        input: &EnqueueChatTurnInput,
    ) -> Result<
        (
            AgentChatSessionRecord,
            AgentChatMessageRecord,
            AgentChatTurnRecord,
        ),
        OwnerError,
    >;

    async fn list_chat_turns_for_session(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<Vec<AgentChatTurnRecord>, OwnerError>;

    /// Lists the newest `limit` turns strictly before `before_turn_seq` (ordered `turn_seq ASC`),
    /// returning `(turns, has_more)`.
    async fn list_chat_turns_page(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        limit: usize,
        before_turn_seq: Option<i64>,
    ) -> Result<(Vec<AgentChatTurnRecord>, bool), OwnerError>;

    /// Lists all active (`running` or `queued`) chat turns across organizations for startup
    /// restart recovery, ordered by `(org_id, session_id, turn_seq ASC)`.
    async fn list_active_chat_turns(&self) -> Result<Vec<AgentChatTurnRecord>, OwnerError>;

    /// Lists active (`running` or `queued`) chat turns for `org_id` joined with lightweight
    /// session metadata (`agent_id`, `title`, `project_id`, `ticket_id`) in a single query,
    /// ordered by `(session_id ASC, turn_seq ASC)`.
    async fn list_active_chat_turns_with_context_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ActiveChatTurnContext>, OwnerError>;

    async fn get_chat_turn(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
    ) -> Result<Option<AgentChatTurnRecord>, OwnerError>;

    async fn claim_next_queued_chat_turn(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<ClaimNextChatTurnResult, OwnerError>;

    /// Record the first owner Stop without releasing the session to another worker.
    async fn request_chat_turn_interrupt(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<AgentChatTurnRecord, OwnerError>;

    /// Extend the original generation's lease even while the provider is stopping.
    async fn renew_chat_turn_lease(
        &self,
        claim: &AgentChatTurnRecord,
    ) -> Result<ChatLeaseRenewal, OwnerError>;
    async fn requeue_claimed_chat_turn(
        &self,
        claim: &AgentChatTurnRecord,
    ) -> Result<bool, OwnerError>;

    async fn complete_chat_turn(
        &self,
        input: &CompleteChatTurnInput,
    ) -> Result<CompleteChatTurnResult, OwnerError> {
        self.complete_chat_turn_checked(input, false, None).await
    }

    /// Recovery requires an orphan. Workers must supply their original claim generation,
    /// including for fallback failures. Check both under the turn lock before writing.
    async fn complete_chat_turn_checked(
        &self,
        input: &CompleteChatTurnInput,
        only_if_orphaned: bool,
        claim_generation: Option<i64>,
    ) -> Result<CompleteChatTurnResult, OwnerError> {
        self.complete_chat_turn_with_effects(
            input,
            only_if_orphaned,
            claim_generation,
            &ChatTurnEffects::default(),
        )
        .await
        .map(|(completion, _)| completion)
    }

    /// Fence the provider handle and final events in the same transaction as the reply.
    async fn complete_chat_turn_with_effects(
        &self,
        input: &CompleteChatTurnInput,
        only_if_orphaned: bool,
        claim_generation: Option<i64>,
        effects: &ChatTurnEffects,
    ) -> Result<(CompleteChatTurnResult, Vec<AgentChatEventRecord>), OwnerError>;

    async fn cancel_queued_chat_turn(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<Option<(AgentChatTurnRecord, AgentChatEventRecord)>, OwnerError>;

    async fn append_chat_event(
        &self,
        input: &AppendChatEventInput,
    ) -> Result<AgentChatEventRecord, OwnerError>;

    async fn list_chat_events_since(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        since_seq: i64,
    ) -> Result<Vec<AgentChatEventRecord>, OwnerError>;

    /// Lists persisted chat events with `seq > since_seq`, optionally omitting `delta_text`
    /// events belonging to terminal turns while retaining `delta_text` events for active
    /// (`queued` / `running`) turns. Also returns the authoritative `MAX(seq)` across ALL
    /// persisted events for the session (including excluded deltas).
    async fn list_chat_events_since_filtered(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        since_seq: i64,
        exclude_historical_deltas: bool,
    ) -> Result<(Vec<AgentChatEventRecord>, i64), OwnerError>;

    /// Lists only session telemetry events (`context_usage_updated`, `context_compacted`,
    /// `sub_agent_updated`) ordered chronologically by `seq` without scanning tool/delta history.
    async fn list_chat_telemetry_events(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<Vec<AgentChatEventRecord>, OwnerError>;

    async fn get_chat_runtime_handle(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<Option<AgentChatRuntimeHandleRecord>, OwnerError>;

    async fn upsert_chat_runtime_handle(
        &self,
        record: &AgentChatRuntimeHandleRecord,
    ) -> Result<(), OwnerError>;

    async fn delete_chat_runtime_handle(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<bool, OwnerError>;

    async fn mark_chat_session_read(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        read_seq: Option<i64>,
    ) -> Result<Option<AgentChatSessionRecord>, OwnerError>;

    /// Atomically advances `last_read_seq` over `approval_resolved_seq` and clears
    /// `needs_attention` if and only if zero pending chat approvals or questions remain and no
    /// newer attention-requiring event arrived after `baseline_seq` (excluding
    /// `approval_resolved_seq`).
    async fn clear_chat_session_attention_after_approval(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        baseline_seq: i64,
        approval_resolved_seq: i64,
    ) -> Result<Option<AgentChatSessionRecord>, OwnerError>;

    /// Atomically clears `needs_attention` on a chat session (without modifying `last_read_seq`)
    /// if and only if zero pending approvals and zero pending questions remain and no newer
    /// attention-requiring event arrived after `answered_seq`.
    async fn clear_chat_session_attention_if_idle(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        answered_seq: i64,
    ) -> Result<Option<AgentChatSessionRecord>, OwnerError>;

    async fn set_chat_session_worktree_path(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        worktree_path: &str,
    ) -> Result<(), OwnerError>;

    async fn list_runtime_provider_configs(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<RuntimeProviderConfigRecord>, OwnerError>;

    async fn get_runtime_provider_config(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
    ) -> Result<Option<RuntimeProviderConfigRecord>, OwnerError>;

    async fn upsert_runtime_provider_config(
        &self,
        record: &RuntimeProviderConfigRecord,
    ) -> Result<RuntimeProviderConfigRecord, OwnerError>;

    async fn list_all_runtime_provider_configs(
        &self,
    ) -> Result<Vec<RuntimeProviderConfigRecord>, OwnerError>;

    // -----------------------------------------------------------------------
    // Linked Remote Hosts & Per-Agent Single-Harness Auth (`0014`)
    // -----------------------------------------------------------------------

    async fn list_linked_hosts(&self, org_id: &OrgId) -> Result<Vec<LinkedHostRecord>, OwnerError>;

    async fn get_linked_host(
        &self,
        org_id: &OrgId,
        host_id: &HostId,
    ) -> Result<Option<LinkedHostRecord>, OwnerError>;

    async fn find_linked_host_by_token_hash(
        &self,
        token_hash: &str,
    ) -> Result<Option<LinkedHostRecord>, OwnerError>;

    async fn create_host_pairing_token(
        &self,
        record: &HostPairingTokenRecord,
    ) -> Result<HostPairingTokenRecord, OwnerError>;

    async fn consume_host_pairing_token_and_create_host(
        &self,
        input: &ConsumeHostPairingInput,
    ) -> Result<LinkedHostRecord, OwnerError>;

    async fn update_linked_host_presence(
        &self,
        input: &UpdateLinkedHostPresenceInput,
    ) -> Result<Option<LinkedHostRecord>, OwnerError>;

    async fn update_linked_host(
        &self,
        input: &UpdateLinkedHostInput,
    ) -> Result<Option<LinkedHostRecord>, OwnerError>;

    async fn revoke_linked_host(
        &self,
        org_id: &OrgId,
        host_id: &HostId,
    ) -> Result<bool, OwnerError>;

    async fn list_agent_harness_auth_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<AgentHarnessAuthRecord>, OwnerError>;

    async fn get_agent_harness_auth(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<AgentHarnessAuthRecord>, OwnerError>;

    async fn upsert_agent_harness_auth(
        &self,
        record: &AgentHarnessAuthRecord,
    ) -> Result<AgentHarnessAuthRecord, OwnerError>;

    async fn delete_agent_harness_auth(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<bool, OwnerError>;

    async fn list_org_runtime_model_policies(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<OrgRuntimeModelPolicyRecord>, OwnerError>;

    async fn get_org_runtime_model_policy(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
    ) -> Result<Option<OrgRuntimeModelPolicyRecord>, OwnerError>;

    async fn upsert_org_runtime_model_policy(
        &self,
        record: &OrgRuntimeModelPolicyRecord,
    ) -> Result<OrgRuntimeModelPolicyRecord, OwnerError>;

    // -----------------------------------------------------------------------
    // Structured Agent-to-Agent Communication Rooms (`0015`)
    // -----------------------------------------------------------------------

    async fn list_comms_rooms_for_org(
        &self,
        org_id: &OrgId,
        status: Option<CommsRoomStatus>,
        limit: usize,
    ) -> Result<Vec<CommsRoomRecord>, OwnerError>;

    async fn get_comms_room(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<Option<CommsRoomRecord>, OwnerError>;

    async fn create_comms_room(
        &self,
        input: &NewCommsRoomInput,
    ) -> Result<(CommsRoomRecord, Vec<CommsParticipantRecord>), OwnerError>;

    async fn list_comms_participants(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<Vec<CommsParticipantRecord>, OwnerError>;

    async fn list_comms_participants_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<CommsParticipantRecord>, OwnerError>;

    async fn add_comms_participant(
        &self,
        participant: &CommsParticipantRecord,
        upgrade_to_cross_team: bool,
    ) -> Result<CommsParticipantRecord, OwnerError>;

    async fn list_comms_messages(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<Vec<CommsMessageRecord>, OwnerError>;

    async fn list_latest_comms_messages_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<HashMap<RoomId, (CommsMessageRecord, u64)>, OwnerError>;

    async fn append_comms_message(
        &self,
        input: &AppendCommsMessageInput,
    ) -> Result<(CommsRoomRecord, CommsMessageRecord), OwnerError>;

    /// Atomically appends a room message and enqueues all mentioned turns under a single
    /// room lock / transaction, rejecting closed rooms and non-participant agent senders.
    /// Reports atomically whether an owner message transitioned `needs_owner_input`/`paused`
    /// (with matching escalation card) to `active`, and treats an existing `(org_id, room_id, id)`
    /// idempotently.
    async fn append_comms_message_and_enqueue_turns(
        &self,
        input: &AppendCommsMessageInput,
        turns: &[EnqueueCommsTurnInput],
    ) -> Result<AppendCommsMessageResult, OwnerError> {
        self.append_comms_message_and_enqueue_turns_checked(input, turns, None)
            .await
    }

    /// A worker fallback must still own its running turn under the same lock as
    /// the message insert and all follow-up enqueues.
    async fn append_comms_message_and_enqueue_turns_checked(
        &self,
        input: &AppendCommsMessageInput,
        turns: &[EnqueueCommsTurnInput],
        claim: Option<&CommsTurnRecord>,
    ) -> Result<AppendCommsMessageResult, OwnerError>;

    async fn enqueue_comms_turns(
        &self,
        turns: &[EnqueueCommsTurnInput],
    ) -> Result<Vec<CommsTurnRecord>, OwnerError>;

    async fn list_comms_turns(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<Vec<CommsTurnRecord>, OwnerError>;

    async fn list_active_comms_turns(&self) -> Result<Vec<CommsTurnRecord>, OwnerError>;

    /// Lists active (`running` or `queued`) comms turns for `org_id` joined with lightweight
    /// room metadata (`title`, `project_id`, `ticket_id`) in a single query, ordered by
    /// `(created_at ASC, id ASC)`.
    async fn list_active_comms_turns_with_context_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ActiveCommsTurnContext>, OwnerError>;

    async fn claim_next_queued_comms_turn(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<ClaimNextCommsTurnResult, OwnerError> {
        self.claim_next_queued_comms_turn_with_lease(org_id, room_id, None)
            .await
    }

    async fn claim_next_queued_comms_turn_with_lease(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        lease: Option<ChronoDuration>,
    ) -> Result<ClaimNextCommsTurnResult, OwnerError>;

    /// Returns an undispatched claim to its queue and refunds its room turn count.
    async fn requeue_claimed_comms_turn(&self, claim: &CommsTurnRecord)
    -> Result<bool, OwnerError>;

    async fn complete_comms_turn(
        &self,
        input: &CompleteCommsTurnInput,
    ) -> Result<Option<CommsTurnRecord>, OwnerError> {
        Ok(self
            .transition_comms_turn(input, false)
            .await?
            .map(|(turn, _)| turn))
    }

    /// Returns the stored turn and whether this call won the terminal transition.
    /// Startup recovery also checks lease expiry or loss of the owning session.
    async fn transition_comms_turn(
        &self,
        input: &CompleteCommsTurnInput,
        only_if_orphaned: bool,
    ) -> Result<Option<(CommsTurnRecord, bool)>, OwnerError>;

    /// Extends `leased_until` on a currently `running` room turn so multi-replica lease expiry
    /// does not reclaim a turn while it is actively paused waiting on owner approval.
    async fn renew_comms_turn_lease(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: &RoomTurnId,
        lease: ChronoDuration,
    ) -> Result<bool, OwnerError>;

    /// Atomically transitions a `running` comms turn to `failed` ONLY IF it is still `running`
    /// and its effective lease deadline (`max(COALESCE(started_at, created_at) + default_timeout_grace,
    /// COALESCE(leased_until, COALESCE(started_at, created_at) + default_timeout_grace))`) is
    /// `<= now`. Returns `Ok(true)` when this call transitioned the turn, or `Ok(false)` if the
    /// turn is no longer `running` or its lease was renewed past `now`.
    async fn fail_stale_running_comms_turn_if_expired(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: &RoomTurnId,
        now: DateTime<Utc>,
        default_timeout_grace: ChronoDuration,
        error_message: &str,
    ) -> Result<bool, OwnerError>;

    async fn pause_comms_room(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        status: CommsRoomStatus,
        pause_reason: &str,
        escalation_card_id: Option<&DecisionCardId>,
    ) -> Result<Option<CommsRoomRecord>, OwnerError>;

    /// Atomically escalates an active room to `needs_owner_input` and persists its Decision
    /// Inbox card inside a single transaction/lock. Rejects `closed` or `paused` rooms, and
    /// returns the existing escalation card idempotently if already `needs_owner_input`.
    async fn escalate_comms_room(
        &self,
        input: &EscalateCommsRoomInput,
    ) -> Result<EscalateCommsRoomResult, OwnerError>;

    /// Atomically reverts a direct (non-card) `needs_owner_input` room escalation back to
    /// `active` when follow-up question persistence fails, preventing orphaned paused rooms.
    async fn revert_comms_room_direct_escalation(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<bool, OwnerError>;

    async fn continue_comms_room(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        extend_by: i32,
    ) -> Result<Option<CommsRoomRecord>, OwnerError>;

    async fn close_comms_room(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<Option<CloseCommsRoomResult>, OwnerError>;

    async fn append_comms_event(
        &self,
        input: &AppendCommsEventInput,
    ) -> Result<CommsEventRecord, OwnerError>;

    async fn list_comms_events(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        since_seq: i64,
    ) -> Result<Vec<CommsEventRecord>, OwnerError>;

    /// Lists persisted room events with `seq > since_seq` in ascending `seq` order.
    ///
    /// When `exclude_historical_deltas` is `true`, `limit` bounds ONLY non-`delta_text`
    /// (historical/lifecycle) events (taking the latest `limit` such events), while ALL
    /// `delta_text` events belonging to currently active (`queued`/`running`) turns are returned
    /// un-truncated and merged in ascending `seq` order (completed-turn deltas are excluded).
    /// When `exclude_historical_deltas` is `false`, returns at most the latest `limit` events of
    /// any type.
    async fn list_comms_events_filtered(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        since_seq: i64,
        exclude_historical_deltas: bool,
        limit: usize,
    ) -> Result<Vec<CommsEventRecord>, OwnerError>;

    /// Lists persisted events for a single comms turn matching `event_type`, ordered by `seq ASC`.
    async fn list_comms_turn_events_by_type(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: &RoomTurnId,
        event_type: &str,
    ) -> Result<Vec<CommsEventRecord>, OwnerError>;

    /// Returns the latest persisted `approval_resolved` event (highest `seq`) for a specific
    /// `decision_card_id` within a comms room, without truncating to a recent-event window.
    async fn get_latest_comms_approval_resolved_event(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        card_id: &DecisionCardId,
    ) -> Result<Option<CommsEventRecord>, OwnerError>;

    /// Returns the number of currently unresolved mid-turn approval requests per comms room for an
    /// organization, excluding closed rooms and non-active turns.
    async fn list_pending_comms_approval_counts_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<HashMap<RoomId, u32>, OwnerError>;

    /// Returns the number of currently unresolved mid-turn approval requests for a single comms
    /// room, excluding closed rooms and non-active turns.
    async fn count_pending_comms_approvals_for_room(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<u32, OwnerError>;

    /// Checks whether a specific turn persisted a room-level action event
    /// (`participant_invited`, `room_escalated`, or `room_closed`) without loading or cloning
    /// streamed `delta_text` rows.
    async fn has_comms_turn_room_action_event(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: &RoomTurnId,
    ) -> Result<bool, OwnerError>;

    /// Deletes persisted `delta_text` rows for a finalized turn after its terminal lifecycle
    /// event has been recorded, preserving monotonic `MAX(seq)` while bounding table growth.
    async fn prune_comms_turn_deltas(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: &RoomTurnId,
    ) -> Result<u64, OwnerError>;

    // -----------------------------------------------------------------------
    // Inline Agent Questions (`0017`)
    // -----------------------------------------------------------------------

    async fn create_agent_question(
        &self,
        req: CreateAgentQuestionRecord,
    ) -> Result<super::types::AgentQuestionItem, OwnerError>;

    async fn get_agent_question(
        &self,
        org_id: &OrgId,
        question_id: &str,
    ) -> Result<Option<super::types::AgentQuestionItem>, OwnerError>;

    async fn list_agent_questions_for_chat(
        &self,
        org_id: &OrgId,
        chat_session_id: &ChatSessionId,
    ) -> Result<Vec<super::types::AgentQuestionItem>, OwnerError>;

    async fn list_agent_questions_for_room(
        &self,
        org_id: &OrgId,
        comms_room_id: &RoomId,
    ) -> Result<Vec<super::types::AgentQuestionItem>, OwnerError>;

    async fn list_pending_agent_questions_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<super::types::AgentQuestionItem>, OwnerError>;

    async fn find_agent_question_by_escalation_card(
        &self,
        org_id: &OrgId,
        escalation_card_id: &DecisionCardId,
    ) -> Result<Option<super::types::AgentQuestionItem>, OwnerError>;

    async fn answer_agent_question_atomic(
        &self,
        org_id: &OrgId,
        question_id: &str,
        answers: Vec<super::types::AgentQuestionAnswer>,
        note: Option<String>,
        answered_by_user_id: &str,
        linked_card: Option<&LinkedEscalationCardResolution>,
    ) -> Result<Option<super::types::AgentQuestionItem>, OwnerError>;

    async fn dismiss_agent_question_atomic(
        &self,
        org_id: &OrgId,
        question_id: &str,
        dismissed_by_user_id: &str,
        linked_card: Option<&LinkedEscalationCardResolution>,
    ) -> Result<Option<super::types::AgentQuestionItem>, OwnerError>;

    /// Compensating helper: resets a freshly `answered` question back to `pending` when
    /// post-answer delivery fails so the owner can retry cleanly instead of stranding the answer.
    /// For `Comms` questions whose room was concurrently closed (or removed), transitions the
    /// question to `dismissed` (clearing recorded answers) instead of reopening onto a closed room.
    async fn reopen_agent_question_after_delivery_error(
        &self,
        org_id: &OrgId,
        question_id: &str,
    ) -> Result<Option<super::types::AgentQuestionItem>, OwnerError>;
}

/// Optional linked escalation `DecisionCard` resolution settled atomically in the same
/// transaction as answering or dismissing an inline `agent_questions` row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LinkedEscalationCardResolution {
    pub card_id: DecisionCardId,
    pub input: ResolveDecisionCardInput,
}

/// Validated input for creating a new inline `agent_questions` row.
#[derive(Debug, Clone)]
pub struct CreateAgentQuestionRecord {
    pub id: String,
    pub org_id: OrgId,
    pub source_kind: super::types::AgentQuestionSourceKind,
    pub chat_session_id: Option<ChatSessionId>,
    pub comms_room_id: Option<RoomId>,
    pub comms_room_title: Option<String>,
    pub turn_id: Option<String>,
    pub escalation_card_id: Option<DecisionCardId>,
    pub asked_by_agent_id: AgentId,
    pub asked_by_agent_name: String,
    pub title: String,
    pub context: Option<String>,
    pub questions: Vec<super::types::AgentQuestionPrompt>,
}

/// Atomic team metadata/lead update evaluated under lock.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TeamMutation {
    pub name: Option<String>,
    /// `None` leaves `lead_agent_id` unchanged; `Some(None)` clears; `Some(Some(id))` sets.
    pub lead_agent_id: Option<Option<AgentId>>,
}

/// Persisted multi-agent communication room (`agent_comms_rooms`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommsRoomRecord {
    pub id: RoomId,
    pub org_id: OrgId,
    pub title: String,
    pub topic: String,
    pub kind: CommsRoomKind,
    pub status: CommsRoomStatus,
    pub pause_reason: Option<String>,
    pub created_by_agent_id: Option<AgentId>,
    pub created_by_owner: bool,
    pub parent_chat_session_id: Option<ChatSessionId>,
    pub product_id: Option<ProductId>,
    pub project_id: Option<ProjectId>,
    pub ticket_id: Option<TicketId>,
    pub turn_count: i32,
    pub turn_limit: i32,
    pub escalation_card_id: Option<DecisionCardId>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub closed_at: Option<DateTime<Utc>>,
}

/// Persisted room participant entry (`agent_comms_participants`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommsParticipantRecord {
    pub room_id: RoomId,
    pub agent_id: AgentId,
    pub org_id: OrgId,
    pub invited_by_agent_id: Option<AgentId>,
    pub invited_by_owner: bool,
    pub joined_at: DateTime<Utc>,
}

/// Persisted room message (`agent_comms_messages`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommsMessageRecord {
    pub id: RoomMessageId,
    pub org_id: OrgId,
    pub room_id: RoomId,
    pub seq: i64,
    pub sender_kind: CommsMessageSenderKind,
    pub sender_agent_id: Option<AgentId>,
    pub turn_id: Option<RoomTurnId>,
    pub content: String,
    pub mentioned_agent_ids: Vec<AgentId>,
    pub model: Option<String>,
    pub tool_summary_json: Option<Value>,
    pub created_at: DateTime<Utc>,
}

/// Persisted `@mention`-triggered room turn (`agent_comms_turns`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommsTurnRecord {
    pub id: RoomTurnId,
    pub org_id: OrgId,
    pub room_id: RoomId,
    pub target_agent_id: AgentId,
    pub triggered_by_message_id: RoomMessageId,
    pub status: CommsTurnStatus,
    pub error_message: Option<String>,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
    pub leased_until: Option<DateTime<Utc>>,
}

/// Active (`queued` or `running`) comms room turn joined with the lightweight room metadata
/// needed for org-scoped live agent presence aggregation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveCommsTurnContext {
    pub turn: CommsTurnRecord,
    pub room_title: String,
    pub project_id: Option<ProjectId>,
    pub ticket_id: Option<TicketId>,
}

/// Persisted room stream event (`agent_comms_events`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommsEventRecord {
    pub org_id: OrgId,
    pub room_id: RoomId,
    pub seq: i64,
    pub turn_id: Option<RoomTurnId>,
    pub event_type: String,
    pub payload_json: Value,
    pub created_at: DateTime<Utc>,
}

/// Input for atomically creating a room and its initial participants.
#[derive(Debug, Clone)]
pub struct NewCommsRoomInput {
    pub room: CommsRoomRecord,
    pub participants: Vec<CommsParticipantRecord>,
}

/// Conflict error returned on transient Postgres serialization/deadlock failures that callers
/// should retry rather than treating as permanent business-rule conflicts.
pub const OWNER_ERR_TRANSIENT_DB_CONFLICT: &str = "transient database conflict, please retry";

/// Conflict error returned when attempting to append to a closed communication room.
pub const COMMS_ERR_ROOM_CLOSED: &str = "comms room is closed";

/// Conflict error returned when a Decision Card resolution targets an escalation card that no
/// longer matches the locked room's active escalation card.
pub const COMMS_ERR_ESCALATION_CARD_MISMATCH: &str =
    "comms room escalation card no longer matches the resolved decision card";

/// Conflict error returned when resuming/continuing a paused room whose `turn_limit` is already
/// at [`dispatch_core::MAX_COMMS_ROOM_TURN_LIMIT`].
pub const COMMS_ERR_MAX_TURN_LIMIT_REACHED: &str =
    "room has reached the maximum allowed turn limit";

/// Conflict error returned when posting to a room that is not active (e.g. manually paused).
pub const COMMS_ERR_ROOM_NOT_ACTIVE: &str =
    "comms room is not active; resume or continue before posting";

/// Extends a room's `turn_limit` by `extend_by` (capped at [`MAX_COMMS_ROOM_TURN_LIMIT`]) when
/// `turn_count >= turn_limit`, or rejects with [`COMMS_ERR_MAX_TURN_LIMIT_REACHED`] when the room
/// is already at the hard ceiling.
pub(crate) fn extend_turn_limit_if_exhausted(
    turn_count: i32,
    turn_limit: i32,
    extend_by: i32,
) -> Result<i32, OwnerError> {
    if turn_count >= turn_limit {
        if turn_limit >= MAX_COMMS_ROOM_TURN_LIMIT {
            return Err(OwnerError::Conflict(COMMS_ERR_MAX_TURN_LIMIT_REACHED));
        }
        return Ok(turn_limit
            .saturating_add(extend_by)
            .min(MAX_COMMS_ROOM_TURN_LIMIT));
    }
    Ok(turn_limit)
}

/// Lifecycle event seed persisted atomically inside `append_comms_message_and_enqueue_turns`
/// under the same room lock / database transaction as the message and turn inserts.
#[derive(Debug, Clone)]
pub enum CommsRoomEventSeed {
    /// Persisted ONLY when `resumed_from_owner_input == true` during the append.
    RoomResumed {
        resumed_by: String,
        decision_card_id: DecisionCardId,
    },
    /// Persisted with the committed message item (`seq`, `created_at`, etc.).
    MessagePosted { sender_name: Option<String> },
}

pub(crate) fn materialize_comms_delivery_events(
    seeds: &[CommsRoomEventSeed],
    room: &CommsRoomRecord,
    message: &CommsMessageRecord,
    resumed_from_owner_input: bool,
) -> Vec<(Option<RoomTurnId>, String, Value)> {
    let mut out = Vec::with_capacity(seeds.len());
    for seed in seeds {
        match seed {
            CommsRoomEventSeed::RoomResumed {
                resumed_by,
                decision_card_id,
            } => {
                if resumed_from_owner_input {
                    out.push((
                        None,
                        "room_resumed".to_string(),
                        serde_json::json!({
                            "room_id": room.id,
                            "status": room.status,
                            "resumed_by": resumed_by,
                            "decision_card_id": decision_card_id,
                        }),
                    ));
                }
            }
            CommsRoomEventSeed::MessagePosted { sender_name } => {
                let item = super::comms_types::CommsMessageItem {
                    id: message.id.clone(),
                    room_id: message.room_id.clone(),
                    seq: message.seq,
                    sender_kind: message.sender_kind,
                    sender_agent_id: message.sender_agent_id.clone(),
                    sender_name: sender_name.clone(),
                    content: message.content.clone(),
                    mentioned_agent_ids: message.mentioned_agent_ids.clone(),
                    model: message.model.clone(),
                    tool_summary_json: message.tool_summary_json.clone(),
                    created_at: message.created_at,
                };
                out.push((
                    message.turn_id.clone(),
                    "message_posted".to_string(),
                    serde_json::json!({ "message": item }),
                ));
            }
        }
    }
    out
}

/// Input for appending a message to a room (optionally resuming `needs_owner_input` or a
/// matching-card `paused` room on owner chime-in / decision card resolution).
#[derive(Debug, Clone)]
pub struct AppendCommsMessageInput {
    pub id: RoomMessageId,
    pub org_id: OrgId,
    pub room_id: RoomId,
    pub sender_kind: CommsMessageSenderKind,
    pub sender_agent_id: Option<AgentId>,
    pub turn_id: Option<RoomTurnId>,
    pub content: String,
    pub mentioned_agent_ids: Vec<AgentId>,
    pub model: Option<String>,
    pub tool_summary_json: Option<Value>,
    pub resume_from_owner_input: bool,
    /// Optional expected `escalation_card_id` verified atomically under the room lock when
    /// `resume_from_owner_input` is `true` so a stale Decision Card resolution racing with a
    /// newer escalation cannot clobber the newer `escalation_card_id`, and a matching `paused`
    /// room can be resumed (extending `turn_limit` if needed) atomically under the same lock.
    pub expected_escalation_card_id: Option<DecisionCardId>,
    /// When `true` alongside `resume_from_owner_input`, verifies atomically under the room
    /// lock / transaction that `room.escalation_card_id.is_none()` and zero pending
    /// `agent_questions` remain for the room before resuming `needs_owner_input -> active`.
    pub require_no_escalation_card: bool,
    pub allow_non_active_for_close: bool,
    /// Optional room lifecycle events persisted atomically inside the same lock / transaction as
    /// the message append (and returned in `AppendCommsMessageResult.persisted_events`).
    pub delivery_events: Vec<CommsRoomEventSeed>,
}

/// Result of atomically appending a room message and enqueueing any mentioned turns.
#[derive(Debug, Clone)]
pub struct AppendCommsMessageResult {
    pub room: CommsRoomRecord,
    pub message: CommsMessageRecord,
    pub enqueued_turns: Vec<CommsTurnRecord>,
    pub resumed_from_owner_input: bool,
    /// `true` when a message with the exact `(org_id, room_id, id)` was already persisted and
    /// returned idempotently without inserting a duplicate message or turns.
    pub already_existed: bool,
    /// Events persisted atomically from `input.delivery_events` during this append.
    pub persisted_events: Vec<CommsEventRecord>,
}

/// Input for atomically escalating an active comms room to `needs_owner_input`.
#[derive(Debug, Clone)]
pub struct EscalateCommsRoomInput {
    pub org_id: OrgId,
    pub room_id: RoomId,
    pub pause_reason: String,
    pub decision_card: Option<DecisionCard>,
    pub inbox_metadata: Value,
}

/// Result of atomically escalating a comms room.
#[derive(Debug, Clone)]
pub struct EscalateCommsRoomResult {
    pub room: CommsRoomRecord,
    pub escalation_card_id: Option<DecisionCardId>,
    pub already_escalated: bool,
}

/// Result of atomically closing a comms room.
#[derive(Debug, Clone)]
pub struct CloseCommsRoomResult {
    pub room: CommsRoomRecord,
    pub cancelled_queued_turns: u64,
    /// `true` iff this call transitioned the room from a non-closed status to `closed`
    /// under the room lock / transaction.
    pub transitioned_to_closed: bool,
    /// Pending inline `agent_questions` for this room atomically dismissed during close.
    pub dismissed_questions: Vec<super::types::AgentQuestionItem>,
}

/// Input for enqueueing a durable `@mention` turn.
#[derive(Debug, Clone)]
pub struct EnqueueCommsTurnInput {
    pub id: RoomTurnId,
    pub org_id: OrgId,
    pub room_id: RoomId,
    pub target_agent_id: AgentId,
    pub triggered_by_message_id: RoomMessageId,
}

/// Outcome of atomically claiming the next queued turn for a room.
#[derive(Debug, Clone)]
pub enum ClaimNextCommsTurnResult {
    Claimed {
        room: CommsRoomRecord,
        turn: CommsTurnRecord,
    },
    TurnLimitReached {
        room: CommsRoomRecord,
    },
    NotActive,
    Empty,
}

/// Input for transitioning a running/queued room turn into a terminal state.
#[derive(Debug, Clone)]
pub struct CompleteCommsTurnInput {
    pub org_id: OrgId,
    pub room_id: RoomId,
    pub turn_id: RoomTurnId,
    pub status: CommsTurnStatus,
    pub error_message: Option<String>,
}

/// Input for appending an ordered room event to `agent_comms_events`.
#[derive(Debug, Clone)]
pub struct AppendCommsEventInput {
    pub org_id: OrgId,
    pub room_id: RoomId,
    pub turn_id: Option<RoomTurnId>,
    pub event_type: String,
    pub payload_json: Value,
}

/// Persisted org-wide allowed-models policy for a single harness (`org_runtime_model_policies`).
/// An empty `allowed_models` vector means unrestricted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrgRuntimeModelPolicyRecord {
    pub org_id: OrgId,
    pub runtime_kind: RuntimeKind,
    pub allowed_models: Vec<String>,
    pub updated_at: DateTime<Utc>,
}

/// Persisted linked remote host record (`linked_hosts`).
///
/// [`std::fmt::Debug`] intentionally redacts `token_hash`.
#[derive(Clone, PartialEq, Eq)]
pub struct LinkedHostRecord {
    pub id: HostId,
    pub org_id: OrgId,
    pub name: String,
    pub kind: String,
    pub token_hash: Option<String>,
    pub status: String,
    pub hostname: Option<String>,
    pub os: Option<String>,
    pub arch: Option<String>,
    pub daemon_version: Option<String>,
    pub installed_runtimes_json: Value,
    pub max_concurrent_runs: Option<u32>,
    pub last_seen_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Mutation input for `PATCH /api/v1/hosts/{host_id}` (renaming remote hosts and/or setting or
/// clearing `max_concurrent_runs` on remote hosts or `host_local`).
#[derive(Debug, Clone)]
pub struct UpdateLinkedHostInput {
    pub org_id: OrgId,
    pub host_id: HostId,
    pub name: Option<String>,
    /// `None` = leave unchanged; `Some(None)` = clear (unlimited); `Some(Some(n))` = hard limit.
    pub max_concurrent_runs: Option<Option<u32>>,
}

impl std::fmt::Debug for LinkedHostRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LinkedHostRecord")
            .field("id", &self.id)
            .field("org_id", &self.org_id)
            .field("name", &self.name)
            .field("kind", &self.kind)
            .field("has_token_hash", &self.token_hash.is_some())
            .field("status", &self.status)
            .field("hostname", &self.hostname)
            .field("os", &self.os)
            .field("arch", &self.arch)
            .field("daemon_version", &self.daemon_version)
            .field("max_concurrent_runs", &self.max_concurrent_runs)
            .field("last_seen_at", &self.last_seen_at)
            .finish()
    }
}

/// Persisted short-lived single-use host pairing token (`host_pairing_tokens`).
#[derive(Clone, PartialEq, Eq)]
pub struct HostPairingTokenRecord {
    pub id: String,
    pub org_id: OrgId,
    pub token_hash: String,
    pub label: Option<String>,
    pub expires_at: DateTime<Utc>,
    pub consumed_at: Option<DateTime<Utc>>,
    pub consumed_host_id: Option<HostId>,
    pub created_at: DateTime<Utc>,
}

impl std::fmt::Debug for HostPairingTokenRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HostPairingTokenRecord")
            .field("id", &self.id)
            .field("org_id", &self.org_id)
            .field("label", &self.label)
            .field("expires_at", &self.expires_at)
            .field("consumed_at", &self.consumed_at)
            .field("consumed_host_id", &self.consumed_host_id)
            .finish()
    }
}

/// Input for atomically consuming a single-use pairing token and registering a linked remote host.
#[derive(Clone, PartialEq, Eq)]
pub struct ConsumeHostPairingInput {
    pub pairing_token_hash: String,
    pub now: DateTime<Utc>,
    pub host_id: HostId,
    pub requested_name: Option<String>,
    pub host_token_hash: String,
    pub hostname: Option<String>,
    pub os: Option<String>,
    pub arch: Option<String>,
    pub daemon_version: Option<String>,
    pub installed_runtimes_json: Value,
}

impl std::fmt::Debug for ConsumeHostPairingInput {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConsumeHostPairingInput")
            .field("host_id", &self.host_id)
            .field("requested_name", &self.requested_name)
            .field("hostname", &self.hostname)
            .field("os", &self.os)
            .field("arch", &self.arch)
            .field("daemon_version", &self.daemon_version)
            .finish()
    }
}

/// Input for updating live metadata and heartbeat timestamp for a connected linked host.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UpdateLinkedHostPresenceInput {
    pub host_id: HostId,
    pub hostname: Option<String>,
    pub os: Option<String>,
    pub arch: Option<String>,
    pub daemon_version: Option<String>,
    pub installed_runtimes_json: Value,
    pub last_seen_at: DateTime<Utc>,
}

/// Persisted per-agent single-harness auth status and optional encrypted API key/token
/// (`agent_harness_auth`). Never stores CLI OAuth tokens.
#[derive(Clone, PartialEq, Eq)]
pub struct AgentHarnessAuthRecord {
    pub agent_id: AgentId,
    pub org_id: OrgId,
    pub runtime_kind: RuntimeKind,
    pub mode: String,
    pub config_json: Value,
    pub encrypted_secret_blob: Option<Vec<u8>>,
    pub secret_nonce: Option<Vec<u8>>,
    pub account_hint: Option<String>,
    pub last_verified_at: Option<DateTime<Utc>>,
    pub last_status: Option<String>,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl std::fmt::Debug for AgentHarnessAuthRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AgentHarnessAuthRecord")
            .field("agent_id", &self.agent_id)
            .field("org_id", &self.org_id)
            .field("runtime_kind", &self.runtime_kind)
            .field("mode", &self.mode)
            .field("has_secret", &self.encrypted_secret_blob.is_some())
            .field("account_hint", &self.account_hint)
            .field("last_verified_at", &self.last_verified_at)
            .field("last_status", &self.last_status)
            .field("last_error", &self.last_error)
            .finish()
    }
}

/// Persisted org-scoped runtime provider configuration and optional encrypted secret material.
///
/// [`std::fmt::Debug`] intentionally redacts encrypted secret ciphertext and nonce bytes.
#[derive(Clone, PartialEq, Eq)]
pub struct RuntimeProviderConfigRecord {
    pub org_id: OrgId,
    pub runtime_kind: RuntimeKind,
    pub mode: String,
    pub config_json: Value,
    pub encrypted_secret_blob: Option<Vec<u8>>,
    pub secret_nonce: Option<Vec<u8>>,
    pub enabled: bool,
    pub last_verified_at: Option<DateTime<Utc>>,
    pub last_status: Option<String>,
    pub last_error: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

impl std::fmt::Debug for RuntimeProviderConfigRecord {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RuntimeProviderConfigRecord")
            .field("org_id", &self.org_id)
            .field("runtime_kind", &self.runtime_kind)
            .field("mode", &self.mode)
            .field("config_json", &self.config_json)
            .field("has_secret", &self.encrypted_secret_blob.is_some())
            .field("enabled", &self.enabled)
            .field("last_verified_at", &self.last_verified_at)
            .field("last_status", &self.last_status)
            .field("last_error", &self.last_error)
            .field("created_at", &self.created_at)
            .field("updated_at", &self.updated_at)
            .finish()
    }
}

/// Optional runtime metadata persisted alongside an agent row.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AgentMetadata {
    pub model: Option<String>,
    pub profile: Option<String>,
    pub updated_at: Option<DateTime<Utc>>,
}

/// Atomic agent runtime/configuration update evaluated under row/table lock.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct AgentConfigMutation {
    pub name: Option<String>,
    pub role: Option<String>,
    pub team_id: Option<TeamId>,
    pub runtime_kind: Option<RuntimeKind>,
    /// `None` leaves `host_id` unchanged; `Some(None)` clears; `Some(Some(id))` sets.
    pub host_id: Option<Option<HostId>>,
    /// `None` leaves `reports_to` unchanged; `Some(None)` clears; `Some(Some(id))` sets.
    pub reports_to: Option<Option<AgentId>>,
    pub status: Option<AgentStatus>,
    /// `None` leaves `model` unchanged; `Some(None)` clears; `Some(Some(m))` sets.
    pub model: Option<Option<String>>,
    /// `None` leaves `profile` unchanged; `Some(None)` clears; `Some(Some(p))` sets.
    pub profile: Option<Option<String>>,
    /// Optional updated hire-time chat autonomy ceiling.
    pub chat_autonomy_mode: Option<ChatAutonomyMode>,
}

/// Decision card paired with its persisted structured inbox metadata and timestamps.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DecisionCardRecord {
    pub card: DecisionCard,
    pub inbox_metadata: Value,
    pub created_at: DateTime<Utc>,
    pub resolved_at: Option<DateTime<Utc>>,
}

/// Validated owner resolution input passed to atomic decision-card resolution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolveDecisionCardInput {
    pub action: InboxResolutionAction,
    pub selected_option: Option<String>,
    pub note: Option<String>,
    pub terminal_outcome: Option<TerminalOutcome>,
    pub operator_id: String,
}

/// Result returned by [`OwnerBackend::resolve_decision_card_atomic`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolveDecisionCardOutcome {
    pub record: DecisionCardRecord,
    pub answered_questions: u64,
    pub ticket_unblocked: bool,
}

/// Atomic routine update evaluated under row/table lock.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RoutineMutation {
    pub name: Option<String>,
    pub schedule_cron: Option<String>,
    pub prompt_template: Option<String>,
    pub enabled: Option<bool>,
    pub project_id: Option<Option<ProjectId>>,
    pub assigned_agent_id: Option<Option<AgentId>>,
}

impl RoutineMutation {
    /// Returns `true` when the mutation strictly disables (`enabled = Some(false)`) a routine
    /// without altering any other field, mirroring defensive stop semantics under an archived
    /// product.
    pub fn is_defensive_pause_only(&self) -> bool {
        let Self {
            name,
            schedule_cron,
            prompt_template,
            enabled,
            project_id,
            assigned_agent_id,
        } = self;
        *enabled == Some(false)
            && name.is_none()
            && schedule_cron.is_none()
            && prompt_template.is_none()
            && project_id.is_none()
            && assigned_agent_id.is_none()
    }
}

/// Atomic partial product identity update evaluated inside a single DB transaction (`FOR UPDATE`)
/// or in-memory write lock so archiving cannot race with active executions.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProductMutation {
    pub name: Option<String>,
    pub description: Option<String>,
    pub status: Option<ProductStatus>,
}

/// Persisted interactive agent chat session paired with computed transcript rollup metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentChatSessionRecord {
    pub id: ChatSessionId,
    pub org_id: OrgId,
    pub agent_id: AgentId,
    pub scope_kind: ChatScopeKind,
    pub product_id: Option<ProductId>,
    pub project_id: Option<ProjectId>,
    pub ticket_id: Option<TicketId>,
    pub title: String,
    pub pinned: bool,
    pub status: ChatSessionStatus,
    pub snoozed_until: Option<DateTime<Utc>>,
    pub last_read_seq: i64,
    pub latest_event_seq: i64,
    pub needs_attention: bool,
    pub pending_approval_count: u32,
    pub pending_question_count: u32,
    pub repository: Option<String>,
    pub base_ref: Option<String>,
    pub worktree_path: Option<String>,
    pub autonomy_override: Option<ChatAutonomyMode>,
    pub message_count: u64,
    pub last_message_preview: Option<String>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub last_message_at: DateTime<Utc>,
}

/// Persisted interactive agent chat message belonging to a single session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentChatMessageRecord {
    pub id: ChatMessageId,
    pub org_id: OrgId,
    pub session_id: ChatSessionId,
    pub seq: i64,
    pub role: ChatMessageRole,
    pub content: String,
    pub model: Option<String>,
    pub status: ChatMessageStatus,
    pub created_at: DateTime<Utc>,
}

pub(super) const CHAT_TURN_NOT_ORPHANED: &str = "chat turn is not orphaned";
pub(super) const CHAT_TURN_FINALIZED: &str = "chat turn is already finalized";
pub(super) const CHAT_TURN_NOT_RUNNING: &str = "chat turn is not running";
pub(super) const CHAT_CLAIM_LOST: &str = "chat turn lease lost";
pub(super) const CHAT_LEASE: ChronoDuration = ChronoDuration::seconds(90);

/// Returns on confirmed loss or when the last confirmed lease expires. Race the
/// deadline against both the retry delay and the storage call, which can stall.
pub(super) async fn maintain_turn_lease<F: Future<Output = Result<bool, OwnerError>>>(
    turn_id: &str,
    mut last_renewed_at: tokio::time::Instant,
    lease_duration: Duration,
    max_interval: Duration,
    renew: impl Fn() -> F,
) {
    let interval = (lease_duration / 3).min(max_interval);
    let mut delay = interval.saturating_sub(last_renewed_at.elapsed());
    let mut retry = Duration::from_millis(100);
    loop {
        let (attempt_started, result) = tokio::select! {
            biased;
            _ = tokio::time::sleep_until(last_renewed_at + lease_duration) => return,
            result = async {
                tokio::time::sleep(delay).await;
                let attempt_started = tokio::time::Instant::now();
                (attempt_started, renew().await)
            } => result,
        };
        match result {
            Ok(true) => {
                last_renewed_at = attempt_started;
                delay = interval.saturating_sub(attempt_started.elapsed());
                retry = Duration::from_millis(100);
            }
            Ok(false) => return,
            Err(err) => {
                tracing::warn!(turn_id, error = ?err, "turn lease renewal failed");
                delay = retry;
                retry = (retry * 2).min(Duration::from_secs(2));
            }
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub enum ChatLeaseRenewal {
    Lost,
    Renewed,
    InterruptRequested(String),
}

/// Persisted durable chat turn row in `agent_chat_turns`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentChatTurnRecord {
    pub id: ChatTurnId,
    pub org_id: OrgId,
    pub session_id: ChatSessionId,
    pub turn_seq: i64,
    pub claim_generation: i64,
    pub interrupt_requested_at: Option<DateTime<Utc>>,
    pub interrupt_reason: Option<String>,
    pub mode: ChatTurnMode,
    pub status: ChatTurnStatus,
    pub owner_message_id: Option<ChatMessageId>,
    pub agent_message_id: Option<ChatMessageId>,
    pub checkpoint_ref: Option<String>,
    pub error_summary: Option<String>,
    pub created_at: DateTime<Utc>,
    pub started_at: Option<DateTime<Utc>>,
    pub leased_until: Option<DateTime<Utc>>,
    pub completed_at: Option<DateTime<Utc>>,
}

/// Active (`queued` or `running`) chat turn joined with the lightweight session metadata
/// needed for org-scoped live agent presence aggregation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActiveChatTurnContext {
    pub turn: AgentChatTurnRecord,
    pub agent_id: AgentId,
    pub session_title: String,
    pub project_id: Option<ProjectId>,
    pub ticket_id: Option<TicketId>,
}

/// Persisted ordered chat stream event row in `agent_chat_events`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentChatEventRecord {
    pub org_id: OrgId,
    pub session_id: ChatSessionId,
    pub seq: i64,
    pub turn_id: Option<ChatTurnId>,
    pub event_type: String,
    pub payload_json: Value,
    pub created_at: DateTime<Utc>,
}

/// Persisted upstream runtime session handle in `agent_chat_runtime_handles`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentChatRuntimeHandleRecord {
    pub org_id: OrgId,
    pub session_id: ChatSessionId,
    pub runtime_kind: RuntimeKind,
    pub handle_json: Value,
    pub updated_at: DateTime<Utc>,
}

/// Validated input for creating a new persistent interactive agent chat session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NewChatSessionInput {
    pub id: ChatSessionId,
    pub org_id: OrgId,
    pub agent_id: AgentId,
    pub scope_kind: ChatScopeKind,
    pub product_id: Option<ProductId>,
    pub project_id: Option<ProjectId>,
    pub ticket_id: Option<TicketId>,
    pub title: String,
    pub pinned: bool,
    pub repository: Option<String>,
    pub base_ref: Option<String>,
    pub autonomy_override: Option<ChatAutonomyMode>,
}

/// Atomic partial update for a persistent interactive agent chat session.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ChatSessionMutation {
    pub title: Option<String>,
    pub pinned: Option<bool>,
    pub status: Option<ChatSessionStatus>,
    /// `None` leaves unchanged; `Some(None)` clears snooze; `Some(Some(ts))` sets snooze.
    pub snoozed_until: Option<Option<DateTime<Utc>>>,
    pub needs_attention: Option<bool>,
    /// `None` leaves unchanged; `Some(None)` clears override; `Some(Some(mode))` steps down mode.
    pub autonomy_override: Option<Option<ChatAutonomyMode>>,
}

impl ChatSessionMutation {
    /// Returns `true` when the mutation strictly archives (`status == Some(Archived)`) without
    /// changing any other field, mirroring defensive pause semantics under an archived product.
    pub fn is_defensive_archive_only(&self) -> bool {
        let Self {
            title,
            pinned,
            status,
            snoozed_until,
            needs_attention,
            autonomy_override,
        } = self;
        *status == Some(ChatSessionStatus::Archived)
            && title.is_none()
            && pinned.is_none()
            && snoozed_until.is_none()
            && needs_attention.is_none()
            && autonomy_override.is_none()
    }
}

/// Validated input for appending a message to a persistent interactive agent chat session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendChatMessageInput {
    pub id: ChatMessageId,
    pub org_id: OrgId,
    pub session_id: ChatSessionId,
    pub role: ChatMessageRole,
    pub content: String,
    pub model: Option<String>,
    pub status: ChatMessageStatus,
}

/// Validated input for durably enqueueing an interactive chat turn paired with an owner message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct EnqueueChatTurnInput {
    pub turn_id: ChatTurnId,
    pub owner_message_id: ChatMessageId,
    pub org_id: OrgId,
    pub session_id: ChatSessionId,
    pub mode: ChatTurnMode,
    pub initial_status: ChatTurnStatus,
    pub content: String,
}

/// Result returned by [`OwnerBackend::claim_next_queued_chat_turn`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ClaimNextChatTurnResult {
    /// The next queued turn claimed and transitioned to `running`, if any.
    pub claimed: Option<AgentChatTurnRecord>,
    /// Queued turns cleanly interrupted because the session, product, or agent became inactive.
    pub interrupted: Vec<(AgentChatTurnRecord, AgentChatEventRecord)>,
}

/// Validated input for finalizing a running chat turn and optionally persisting an agent reply.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompleteChatTurnInput {
    pub org_id: OrgId,
    pub session_id: ChatSessionId,
    pub turn_id: ChatTurnId,
    pub status: ChatTurnStatus,
    pub agent_message: Option<AppendChatMessageInput>,
    pub checkpoint_ref: Option<String>,
    pub error_summary: Option<String>,
    pub mark_needs_attention: bool,
}

#[derive(Default)]
pub(super) enum ChatHandleUpdate {
    #[default]
    Unchanged,
    Delete,
    Upsert(AgentChatRuntimeHandleRecord),
}

/// Writes that are valid only if the worker wins completion.
#[derive(Default)]
pub struct ChatTurnEffects {
    pub(super) runtime_handle: ChatHandleUpdate,
    pub(super) events: Vec<crate::runtime::ChatTurnEvent>,
}

impl ChatTurnEffects {
    pub(super) fn events_for<'a>(
        &'a self,
        turn: &'a AgentChatTurnRecord,
    ) -> impl Iterator<Item = AppendChatEventInput> + 'a {
        self.events.iter().map(|event| AppendChatEventInput {
            org_id: turn.org_id.clone(),
            session_id: turn.session_id.clone(),
            turn_id: Some(turn.id.clone()),
            event_type: event.kind().as_str().to_string(),
            payload_json: event.to_payload_json(),
            mark_needs_attention: false,
        })
    }
}

impl CompleteChatTurnInput {
    /// A Stop can race the last renewal. Decide the outcome under the turn lock.
    /// Keep the partial reply and worktree checkpoint only when the provider itself
    /// stopped. A result that finished before the Stop is discarded as a whole.
    pub(super) fn interrupted(&self, reason: String) -> Self {
        let stopped = self.status == ChatTurnStatus::Interrupted;
        Self {
            org_id: self.org_id.clone(),
            session_id: self.session_id.clone(),
            turn_id: self.turn_id.clone(),
            status: ChatTurnStatus::Interrupted,
            agent_message: self.agent_message.clone().filter(|_| stopped),
            checkpoint_ref: self.checkpoint_ref.clone().filter(|_| stopped),
            error_summary: Some(reason),
            mark_needs_attention: false,
        }
    }
}

/// The session, turn, optional reply and terminal event committed together.
pub type CompleteChatTurnResult = (
    AgentChatSessionRecord,
    AgentChatTurnRecord,
    Option<AgentChatMessageRecord>,
    AgentChatEventRecord,
);

pub(super) fn terminal_chat_event(
    turn: &AgentChatTurnRecord,
    reply: Option<&AgentChatMessageRecord>,
) -> AppendChatEventInput {
    use crate::runtime::ChatTurnEvent;

    let event = match turn.status {
        ChatTurnStatus::Completed => ChatTurnEvent::TurnCompleted {
            final_text: reply.map(|r| r.content.clone()).unwrap_or_default(),
            model: reply.and_then(|r| r.model.clone()),
        },
        ChatTurnStatus::Interrupted => ChatTurnEvent::TurnInterrupted {
            partial_text: reply.map(|m| m.content.clone()),
            reason: turn
                .error_summary
                .clone()
                .unwrap_or_else(|| "Interrupted by owner".into()),
        },
        ChatTurnStatus::Failed | ChatTurnStatus::Unavailable => ChatTurnEvent::TurnFailed {
            error: turn
                .error_summary
                .clone()
                .unwrap_or_else(|| "Turn failed".into()),
            retryable: turn.status == ChatTurnStatus::Failed,
        },
        ChatTurnStatus::Queued | ChatTurnStatus::Running => {
            unreachable!("validated terminal status")
        }
    };
    AppendChatEventInput {
        org_id: turn.org_id.clone(),
        session_id: turn.session_id.clone(),
        turn_id: Some(turn.id.clone()),
        event_type: event.kind().as_str().to_string(),
        payload_json: event.to_payload_json(),
        mark_needs_attention: false,
    }
}

/// Validated input for appending an ordered event to `agent_chat_events`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendChatEventInput {
    pub org_id: OrgId,
    pub session_id: ChatSessionId,
    pub turn_id: Option<ChatTurnId>,
    pub event_type: String,
    pub payload_json: Value,
    pub mark_needs_attention: bool,
}

/// Builds a concise single-line preview (up to 140 characters) for session list summaries.
pub fn format_chat_message_preview(content: &str) -> Option<String> {
    let collapsed = content.split_whitespace().collect::<Vec<_>>().join(" ");
    if collapsed.is_empty() {
        return None;
    }
    const MAX_PREVIEW_CHARS: usize = 140;
    let mut chars = collapsed.chars();
    let head: String = chars.by_ref().take(MAX_PREVIEW_CHARS).collect();
    if chars.next().is_some() {
        Some(format!("{}…", head.trim_end()))
    } else {
        Some(head)
    }
}

/// Atomic partial product policy update evaluated inside a single DB transaction (`FOR UPDATE`)
/// or in-memory write lock so concurrent PATCHes to different fields never overwrite each other.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ProductPolicyMutation {
    pub allowed_repositories: Option<BTreeSet<RepoIdentifier>>,
    pub allowed_environments: Option<Vec<TargetEnvironment>>,
    pub allowed_actions: Option<Vec<ActionType>>,
    pub auto_merge_repositories: Option<Vec<String>>,
    pub execution_guardrails: Option<ExecutionGuardrails>,
    pub project_guardrails: Option<ProjectGuardrails>,
}

/// Applies a partial [`ProductPolicyMutation`] to a locked `(existing_policy, existing_auto_merge)`
/// pair and validates `auto_merge_repositories ⊆ allowed_repositories`.
pub fn merge_locked_product_policy(
    existing: ProductPolicy,
    existing_auto_merge: Vec<String>,
    mutation: &ProductPolicyMutation,
) -> Result<(ProductPolicy, Vec<String>), OwnerError> {
    let next_repos = mutation
        .allowed_repositories
        .clone()
        .unwrap_or_else(|| existing.scope.repositories().clone());
    let next_envs = mutation
        .allowed_environments
        .clone()
        .unwrap_or_else(|| existing.scope.environments().iter().cloned().collect());
    let next_actions = mutation
        .allowed_actions
        .clone()
        .unwrap_or_else(|| existing.scope.actions().iter().copied().collect());

    let next_scope = PolicyScope::new(next_repos.clone(), next_envs, next_actions)
        .map_err(|_| OwnerError::BadRequest("invalid product policy scope"))?;

    let next_auto_merge: Vec<String> = match &mutation.auto_merge_repositories {
        Some(raw_list) => {
            let mut set = BTreeSet::new();
            for raw in raw_list {
                let parsed = RepoIdentifier::parse(raw.trim()).map_err(|_| {
                    OwnerError::BadRequest(
                        "auto_merge_repositories must use canonical `<owner>/<repo>` format",
                    )
                })?;
                if !next_repos.contains(&parsed) {
                    return Err(OwnerError::BadRequest(
                        "auto_merge_repositories must be a subset of allowed_repositories",
                    ));
                }
                set.insert(parsed.as_str().to_string());
            }
            set.into_iter().collect()
        }
        None => {
            let mut filtered: Vec<String> = existing_auto_merge
                .into_iter()
                .filter(|r| {
                    RepoIdentifier::parse(r)
                        .map(|id| next_repos.contains(&id))
                        .unwrap_or(false)
                })
                .collect();
            filtered.sort();
            filtered.dedup();
            filtered
        }
    };

    let updated = ProductPolicy {
        org_id: existing.org_id,
        product_id: existing.product_id,
        scope: next_scope,
        execution_guardrails: mutation
            .execution_guardrails
            .unwrap_or(existing.execution_guardrails),
        project_guardrails: mutation
            .project_guardrails
            .unwrap_or(existing.project_guardrails),
    };
    Ok((updated, next_auto_merge))
}

/// Target execution reconciliation details when resolving an `is_unknown_outcome_hold` card.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HoldReconciliationTarget {
    pub execution_id: Option<ExecutionId>,
    pub terminal_outcome: TerminalOutcome,
    pub note: String,
}

/// Planned mutation returned by [`resolve_locked_decision_card`].
#[derive(Debug, Clone)]
pub enum DecisionCardResolutionPlan {
    /// Non-terminal follow-up question (`ask_question`): card remains pending with recorded note.
    FollowUpPending {
        card: DecisionCard,
        inbox_metadata: Value,
    },
    /// Terminal card resolution.
    Resolved {
        card: DecisionCard,
        inbox_metadata: Value,
        answer_text: String,
        should_unblock: bool,
        hold_reconciliation: Option<HoldReconciliationTarget>,
    },
}

/// Computes effective project guardrails by clamping any persisted per-project guardrail override to the
/// parent product's ceiling (so narrowing product policy never allows child projects to exceed it).
pub fn effective_project_guardrails(
    project_override: Option<ProjectGuardrails>,
    product_ceiling: ProjectGuardrails,
) -> ProjectGuardrails {
    match project_override {
        Some(custom) => ProjectGuardrails::new(
            custom
                .max_active_secs()
                .min(product_ceiling.max_active_secs()),
            custom.max_attempts().min(product_ceiling.max_attempts()),
            custom
                .max_review_rounds()
                .min(product_ceiling.max_review_rounds()),
        )
        .unwrap_or(product_ceiling),
        None => product_ceiling,
    }
}

/// Extracted available decision options from a [`DecisionCard`] and its `inbox_metadata`.
pub fn extract_card_options(card: &DecisionCard, inbox_metadata: &Value) -> Vec<String> {
    if let DecisionCardKind::ClarificationQuestion { options, .. } = card.kind()
        && !options.is_empty()
    {
        return options.clone();
    }
    if let Some(arr) = inbox_metadata.get("options").and_then(Value::as_array) {
        let parsed: Vec<String> = arr
            .iter()
            .filter_map(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .collect();
        if !parsed.is_empty() {
            return parsed;
        }
    }
    Vec::new()
}

/// Canonical `OwnerError::Conflict` message returned by every backend when a Decision Inbox card
/// has already been resolved concurrently.
pub(crate) const DECISION_CARD_ALREADY_RESOLVED_ERR: &str = "decision card is already resolved";

/// Applies `input` to a locked pending [`DecisionCard`], validating options/notes and returning
/// a [`DecisionCardResolutionPlan`] describing either a non-terminal follow-up (`ask_question`) or
/// a terminal resolution with optional execution-hold reconciliation.
pub fn resolve_locked_decision_card(
    card: &DecisionCard,
    inbox_metadata: &Value,
    input: &ResolveDecisionCardInput,
    now: DateTime<Utc>,
) -> Result<DecisionCardResolutionPlan, OwnerError> {
    if !card.is_pending() {
        return Err(OwnerError::Conflict(DECISION_CARD_ALREADY_RESOLVED_ERR));
    }

    let available_options = extract_card_options(card, inbox_metadata);
    let note_trimmed = input
        .note
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    if input.action != InboxResolutionAction::ChooseAlternative
        && input
            .selected_option
            .as_deref()
            .is_some_and(|s| !s.trim().is_empty())
    {
        return Err(OwnerError::BadRequest(
            "selected_option is only valid when action is choose_alternative",
        ));
    }
    let is_unknown_hold = matches!(
        card.kind(),
        DecisionCardKind::EscalationHoldResolution {
            is_unknown_outcome_hold: true,
            ..
        }
    );
    if !is_unknown_hold && input.terminal_outcome.is_some() {
        return Err(OwnerError::BadRequest(
            "terminal_outcome is only valid when reconciling an unknown-outcome hold",
        ));
    }

    // `ask_question` is strictly non-terminal: it appends the owner's follow-up question to
    // `inbox_metadata` while keeping the card pending (preserving linked holds and blocked state).
    if input.action == InboxResolutionAction::AskQuestion {
        if input.terminal_outcome.is_some() {
            return Err(OwnerError::BadRequest(
                "terminal_outcome cannot be specified when asking a follow-up question",
            ));
        }
        let Some(note) = note_trimmed else {
            return Err(OwnerError::BadRequest(
                "note is required when asking a follow-up question",
            ));
        };
        let mut next_meta = inbox_metadata.as_object().cloned().unwrap_or_default();
        let mut follow_ups = next_meta
            .get("follow_up_questions")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        follow_ups.push(json!({
            "asked_by": input.operator_id,
            "question": note,
            "asked_at": now.to_rfc3339(),
        }));
        if follow_ups.len() > 50 {
            let drain_count = follow_ups.len() - 50;
            follow_ups.drain(0..drain_count);
        }
        next_meta.insert("follow_up_questions".to_string(), Value::Array(follow_ups));
        next_meta.insert("last_action".to_string(), json!(input.action));
        next_meta.insert("last_note".to_string(), json!(note));
        return Ok(DecisionCardResolutionPlan::FollowUpPending {
            card: card.clone(),
            inbox_metadata: Value::Object(next_meta),
        });
    }

    let mut next_card = card.clone();
    let mut hold_reconciliation: Option<HoldReconciliationTarget> = None;

    let (answer_text, chosen_option) = match input.action {
        InboxResolutionAction::Accept => {
            let note = note_trimmed.clone();
            match card.kind() {
                DecisionCardKind::ClarificationQuestion { options, .. } => {
                    let answer = note
                        .clone()
                        .or_else(|| options.first().cloned())
                        .unwrap_or_else(|| "Accepted recommendation".to_string());
                    next_card
                        .answer_clarification(answer.clone(), &input.operator_id)
                        .map_err(map_decision_err)?;
                    (answer, options.first().cloned())
                }
                DecisionCardKind::PlanActionApproval { .. } => {
                    next_card
                        .approve_plan_action(note.clone(), &input.operator_id)
                        .map_err(map_decision_err)?;
                    (
                        note.unwrap_or_else(|| "Approved by owner".to_string()),
                        None,
                    )
                }
                DecisionCardKind::InfraExactPlanApproval { plan_sha256, .. } => {
                    next_card
                        .approve_infra_exact_plan(
                            plan_sha256.clone(),
                            note.clone(),
                            &input.operator_id,
                        )
                        .map_err(map_decision_err)?;
                    (
                        note.unwrap_or_else(|| "Exact infrastructure plan approved".to_string()),
                        None,
                    )
                }
                DecisionCardKind::EscalationHoldResolution {
                    execution_id,
                    is_unknown_outcome_hold,
                    ..
                } => {
                    if *is_unknown_outcome_hold {
                        let Some(terminal_outcome) = input.terminal_outcome else {
                            return Err(OwnerError::BadRequest(
                                "terminal_outcome is required to reconcile an unknown-outcome hold",
                            ));
                        };
                        let resolution_note = note.unwrap_or_else(|| {
                            format!(
                                "Owner manually reconciled unknown-outcome hold as {}",
                                terminal_outcome_str(terminal_outcome)
                            )
                        });
                        next_card
                            .reconcile_unknown_hold(
                                terminal_outcome,
                                resolution_note.clone(),
                                &input.operator_id,
                            )
                            .map_err(map_decision_err)?;
                        hold_reconciliation = Some(HoldReconciliationTarget {
                            execution_id: execution_id.clone(),
                            terminal_outcome,
                            note: resolution_note.clone(),
                        });
                        (resolution_note, None)
                    } else {
                        let resolution_note =
                            note.unwrap_or_else(|| "Escalation accepted by owner".to_string());
                        next_card
                            .resolve_escalation(resolution_note.clone(), &input.operator_id)
                            .map_err(map_decision_err)?;
                        (resolution_note, None)
                    }
                }
            }
        }
        InboxResolutionAction::ChooseAlternative => {
            if matches!(
                card.kind(),
                DecisionCardKind::EscalationHoldResolution {
                    is_unknown_outcome_hold: true,
                    ..
                }
            ) {
                return Err(OwnerError::BadRequest(
                    "unknown-outcome holds must be reconciled via accept with an explicit terminal_outcome, or use ask_question for a non-terminal follow-up",
                ));
            }
            let Some(raw_option) = input
                .selected_option
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return Err(OwnerError::BadRequest(
                    "selected_option is required when choosing an alternative",
                ));
            };
            if available_options.is_empty() {
                return Err(OwnerError::BadRequest(
                    "this decision card does not define selectable alternative options",
                ));
            }
            let matched = available_options
                .iter()
                .find(|opt| opt.as_str() == raw_option)
                .cloned()
                .ok_or(OwnerError::BadRequest(
                    "selected_option must match one of the decision card's options",
                ))?;
            let summary = match &note_trimmed {
                Some(n) => format!("{matched} — {n}"),
                None => matched.clone(),
            };
            match card.kind() {
                DecisionCardKind::ClarificationQuestion { .. } => {
                    next_card
                        .answer_clarification(summary.clone(), &input.operator_id)
                        .map_err(map_decision_err)?;
                }
                DecisionCardKind::PlanActionApproval { .. } => {
                    if option_is_rejection(inbox_metadata, &matched) {
                        next_card
                            .reject(summary.clone(), &input.operator_id)
                            .map_err(map_decision_err)?;
                    } else {
                        next_card
                            .approve_plan_action(Some(summary.clone()), &input.operator_id)
                            .map_err(map_decision_err)?;
                    }
                }
                DecisionCardKind::InfraExactPlanApproval { .. } => {
                    next_card
                        .reject(
                            format!("Alternative selected: {summary}"),
                            &input.operator_id,
                        )
                        .map_err(map_decision_err)?;
                }
                DecisionCardKind::EscalationHoldResolution { .. } => {
                    if option_is_rejection(inbox_metadata, &matched) {
                        next_card
                            .reject(summary.clone(), &input.operator_id)
                            .map_err(map_decision_err)?;
                    } else {
                        next_card
                            .resolve_escalation(summary.clone(), &input.operator_id)
                            .map_err(map_decision_err)?;
                    }
                }
            }
            (summary, Some(matched))
        }
        InboxResolutionAction::RequestChanges => {
            if matches!(
                card.kind(),
                DecisionCardKind::EscalationHoldResolution {
                    is_unknown_outcome_hold: true,
                    ..
                }
            ) {
                return Err(OwnerError::BadRequest(
                    "unknown-outcome holds must be reconciled via accept with an explicit terminal_outcome, or use ask_question for a non-terminal follow-up",
                ));
            }
            if input.terminal_outcome.is_some() {
                return Err(OwnerError::BadRequest(
                    "terminal_outcome cannot be specified when requesting changes",
                ));
            }
            let Some(note) = note_trimmed.clone() else {
                return Err(OwnerError::BadRequest(
                    "note is required when requesting changes",
                ));
            };
            let formatted = format!("Changes requested: {note}");
            match card.kind() {
                DecisionCardKind::ClarificationQuestion { .. } => {
                    next_card
                        .answer_clarification(formatted.clone(), &input.operator_id)
                        .map_err(map_decision_err)?;
                }
                DecisionCardKind::PlanActionApproval { .. }
                | DecisionCardKind::InfraExactPlanApproval { .. }
                | DecisionCardKind::EscalationHoldResolution { .. } => {
                    next_card
                        .reject(formatted.clone(), &input.operator_id)
                        .map_err(map_decision_err)?;
                }
            }
            (formatted, None)
        }
        InboxResolutionAction::AskQuestion => unreachable!("handled above"),
    };

    // Derive `should_unblock` strictly from the actual resolution outcome: rejections and
    // `RequestChanges` never unblock a linked ticket.
    let should_unblock = input.action != InboxResolutionAction::RequestChanges
        && !chosen_option
            .as_deref()
            .is_some_and(|opt| option_is_rejection(inbox_metadata, opt))
        && matches!(
            next_card.resolution().map(|r| &r.resolution),
            Some(
                DecisionResolution::Answered { .. }
                    | DecisionResolution::Approved { .. }
                    | DecisionResolution::ExactPlanApproved { .. }
                    | DecisionResolution::HoldReconciled { .. }
                    | DecisionResolution::EscalationResolved { .. }
            )
        );

    let mut next_meta = inbox_metadata.as_object().cloned().unwrap_or_default();
    next_meta.insert("resolution_action".to_string(), json!(input.action));
    if let Some(ref opt) = chosen_option {
        next_meta.insert("resolution_selected_option".to_string(), json!(opt));
    }
    if let Some(ref note) = note_trimmed {
        next_meta.insert("resolution_note".to_string(), json!(note));
    }

    Ok(DecisionCardResolutionPlan::Resolved {
        card: next_card,
        inbox_metadata: Value::Object(next_meta),
        answer_text,
        should_unblock,
        hold_reconciliation,
    })
}

pub(crate) const fn terminal_outcome_str(outcome: TerminalOutcome) -> &'static str {
    match outcome {
        TerminalOutcome::Completed => "completed",
        TerminalOutcome::Failed => "failed",
        TerminalOutcome::Cancelled => "cancelled",
    }
}

fn option_is_rejection(inbox_metadata: &Value, option: &str) -> bool {
    if let Some(outcome) = inbox_metadata
        .get("option_outcomes")
        .and_then(Value::as_object)
        .and_then(|map| map.get(option))
        .and_then(Value::as_str)
    {
        return outcome.eq_ignore_ascii_case("reject") || outcome.eq_ignore_ascii_case("defer");
    }
    let lower = option.trim().to_ascii_lowercase();
    lower.starts_with("reject")
        || lower.starts_with("defer")
        || lower.starts_with("decline")
        || lower.starts_with("deny")
        || lower.starts_with("cancel")
}

fn map_decision_err(err: DecisionError) -> OwnerError {
    match err {
        DecisionError::AlreadyResolved(_) => {
            OwnerError::Conflict(DECISION_CARD_ALREADY_RESOLVED_ERR)
        }
        DecisionError::SelfResolutionForbidden { .. } => {
            OwnerError::Conflict("requester cannot self-resolve decision card")
        }
        DecisionError::EmptyField { .. }
        | DecisionError::InvalidOperatorId
        | DecisionError::IncompatibleResolution
        | DecisionError::PlanShaMismatch { .. } => {
            OwnerError::BadRequest("invalid decision card resolution payload")
        }
        _ => OwnerError::Conflict("decision card resolution rejected"),
    }
}
