//! In-memory [`OwnerBackend`] implementation for local development and integration tests.

use std::collections::{HashMap, HashSet};
use std::fmt;

use async_trait::async_trait;
use chrono::Utc;
use dispatch_core::{
    Agent, AgentId, DecisionCard, DecisionCardId, ExecutionId, ExecutionOutcome, ExecutionRecord,
    GoalId, OrgId, OrgRoster, Organization, ProjectId, ProjectPolicy, RepoIdentifier, ReviewGate,
    RosterError, StopControl, StopScope, Team, TicketId,
};
use tokio::sync::RwLock;

use crate::db::{
    ExecutionRunRecord, GoalRecord, PendingQuestionRecord, PendingQuestionStatus,
    PersistedStopControls, SavedViewRecord, TicketRecord,
};

use super::OwnerError;
use super::backend::{OwnerBackend, TicketMutation, resolve_locked_workflow};

#[derive(Default)]
struct MemoryOwnerState {
    roster: OrgRoster,
    organizations: HashMap<OrgId, Organization>,
    project_policies: HashMap<(OrgId, ProjectId), ProjectPolicy>,
    goals: HashMap<(OrgId, GoalId), GoalRecord>,
    tickets: HashMap<(OrgId, TicketId), TicketRecord>,
    executions: HashMap<(OrgId, ExecutionId), ExecutionRunRecord>,
    goal_stops: HashMap<(OrgId, GoalId), StopControl>,
    ticket_stops: HashMap<(OrgId, TicketId), StopControl>,
    decision_cards: HashMap<(OrgId, DecisionCardId), DecisionCard>,
    pending_questions: HashMap<(OrgId, String), PendingQuestionRecord>,
    review_gates: HashMap<(RepoIdentifier, i64), (OrgId, Option<TicketId>, ReviewGate)>,
    saved_views: HashMap<(OrgId, String), SavedViewRecord>,
}

/// Reference in-memory [`OwnerBackend`] used by `AppState::new` and offline test harnesses.
#[derive(Default)]
pub struct InMemoryOwnerBackend {
    inner: RwLock<MemoryOwnerState>,
}

impl fmt::Debug for InMemoryOwnerBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InMemoryOwnerBackend")
            .finish_non_exhaustive()
    }
}

impl InMemoryOwnerBackend {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn seed_organization(&self, org: Organization) -> Result<(), RosterError> {
        let mut guard = self.inner.write().await;
        guard.roster.register_organization(org.clone())?;
        guard.organizations.insert(org.id().clone(), org);
        Ok(())
    }

    pub async fn seed_team(&self, team: Team) -> Result<(), RosterError> {
        self.inner.write().await.roster.register_team(team)
    }

    pub async fn seed_agent(&self, agent: Agent) -> Result<(), RosterError> {
        self.inner.write().await.roster.register_agent(agent)
    }

    pub async fn seed_project_policy(&self, policy: ProjectPolicy) {
        self.inner
            .write()
            .await
            .project_policies
            .insert((policy.org_id.clone(), policy.project_id.clone()), policy);
    }

    pub async fn seed_goal(&self, goal: GoalRecord) {
        self.inner
            .write()
            .await
            .goals
            .insert((goal.org_id.clone(), goal.id.clone()), goal);
    }

    pub async fn seed_ticket(&self, ticket: TicketRecord) {
        self.inner
            .write()
            .await
            .tickets
            .insert((ticket.org_id.clone(), ticket.id.clone()), ticket);
    }

    pub async fn seed_execution(&self, run: ExecutionRunRecord) {
        self.inner.write().await.executions.insert(
            (
                run.record.org_id().clone(),
                run.record.execution_id().clone(),
            ),
            run,
        );
    }

    pub async fn seed_goal_stop(&self, org_id: OrgId, goal_id: GoalId, control: StopControl) {
        self.inner
            .write()
            .await
            .goal_stops
            .insert((org_id, goal_id), control);
    }

    pub async fn seed_ticket_stop(&self, org_id: OrgId, ticket_id: TicketId, control: StopControl) {
        self.inner
            .write()
            .await
            .ticket_stops
            .insert((org_id, ticket_id), control);
    }

    pub async fn seed_decision_card(&self, card: DecisionCard) {
        self.inner
            .write()
            .await
            .decision_cards
            .insert((card.org_id().clone(), card.id().clone()), card);
    }

    pub async fn seed_pending_question(&self, question: PendingQuestionRecord) {
        self.inner
            .write()
            .await
            .pending_questions
            .insert((question.org_id.clone(), question.id.clone()), question);
    }

    pub async fn seed_review_gate(
        &self,
        org_id: OrgId,
        ticket_id: Option<TicketId>,
        gate: ReviewGate,
    ) {
        let key = (gate.pr().repository().clone(), gate.pr().number());
        self.inner
            .write()
            .await
            .review_gates
            .insert(key, (org_id, ticket_id, gate));
    }

    pub async fn seed_saved_view(&self, view: SavedViewRecord) {
        self.inner
            .write()
            .await
            .saved_views
            .insert((view.org_id.clone(), view.id.clone()), view);
    }
}

#[async_trait]
impl OwnerBackend for InMemoryOwnerBackend {
    async fn list_organizations(&self) -> Result<Vec<Organization>, OwnerError> {
        let guard = self.inner.read().await;
        let mut orgs: Vec<Organization> = guard.organizations.values().cloned().collect();
        orgs.sort_by(|a, b| a.id().cmp(b.id()));
        Ok(orgs)
    }

    async fn get_organization(&self, org_id: &OrgId) -> Result<Option<Organization>, OwnerError> {
        let guard = self.inner.read().await;
        Ok(guard.roster.organization(org_id).cloned())
    }

    async fn list_agents_for_org(&self, org_id: &OrgId) -> Result<Vec<Agent>, OwnerError> {
        let guard = self.inner.read().await;
        let mut agents: Vec<Agent> = guard
            .roster
            .agents()
            .filter(|a| a.org_id() == org_id)
            .cloned()
            .collect();
        agents.sort_by(|a, b| a.id().cmp(b.id()));
        Ok(agents)
    }

    async fn get_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<Agent>, OwnerError> {
        let guard = self.inner.read().await;
        Ok(guard
            .roster
            .agent(agent_id)
            .filter(|a| a.org_id() == org_id)
            .cloned())
    }

    async fn list_project_policies_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ProjectPolicy>, OwnerError> {
        let guard = self.inner.read().await;
        let mut policies: Vec<ProjectPolicy> = guard
            .project_policies
            .values()
            .filter(|p| &p.org_id == org_id)
            .cloned()
            .collect();
        policies.sort_by(|a, b| a.project_id.cmp(&b.project_id));
        Ok(policies)
    }

    async fn list_goals_for_org(&self, org_id: &OrgId) -> Result<Vec<GoalRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut goals: Vec<GoalRecord> = guard
            .goals
            .values()
            .filter(|g| &g.org_id == org_id)
            .cloned()
            .collect();
        goals.sort_by(|a, b| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
        Ok(goals)
    }

    async fn get_goal(
        &self,
        org_id: &OrgId,
        goal_id: &GoalId,
    ) -> Result<Option<GoalRecord>, OwnerError> {
        let guard = self.inner.read().await;
        Ok(guard.goals.get(&(org_id.clone(), goal_id.clone())).cloned())
    }

    async fn list_tickets_for_org(&self, org_id: &OrgId) -> Result<Vec<TicketRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut tickets: Vec<TicketRecord> = guard
            .tickets
            .values()
            .filter(|t| &t.org_id == org_id)
            .cloned()
            .collect();
        tickets.sort_by(|a, b| {
            b.updated_at
                .cmp(&a.updated_at)
                .then_with(|| a.created_at.cmp(&b.created_at))
                .then_with(|| a.id.cmp(&b.id))
        });
        Ok(tickets)
    }

    async fn get_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<TicketRecord>, OwnerError> {
        let guard = self.inner.read().await;
        Ok(guard
            .tickets
            .get(&(org_id.clone(), ticket_id.clone()))
            .cloned())
    }

    async fn list_child_tickets(
        &self,
        org_id: &OrgId,
        parent_ticket_id: &TicketId,
    ) -> Result<Vec<TicketRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut children: Vec<TicketRecord> = guard
            .tickets
            .values()
            .filter(|t| {
                &t.org_id == org_id && t.parent_ticket_id.as_ref() == Some(parent_ticket_id)
            })
            .cloned()
            .collect();
        children.sort_by(|a, b| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
        Ok(children)
    }

    async fn create_ticket(&self, ticket: &TicketRecord) -> Result<(), OwnerError> {
        let mut guard = self.inner.write().await;
        let Some(goal) = guard
            .goals
            .get(&(ticket.org_id.clone(), ticket.goal_id.clone()))
        else {
            return Err(OwnerError::NotFound("goal not found in organization"));
        };
        if goal.project_id != ticket.project_id {
            return Err(OwnerError::BadRequest(
                "goal does not belong to the specified project",
            ));
        }
        if matches!(
            goal.status,
            crate::db::GoalStatus::Completed | crate::db::GoalStatus::Cancelled
        ) {
            return Err(OwnerError::Conflict(
                "cannot create tickets under a completed or cancelled goal",
            ));
        }
        let key = (ticket.org_id.clone(), ticket.id.clone());
        if guard.tickets.contains_key(&key) {
            return Err(OwnerError::Conflict("ticket identifier already exists"));
        }
        guard.tickets.insert(key, ticket.clone());
        Ok(())
    }

    async fn mutate_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        mutation: &TicketMutation,
    ) -> Result<bool, OwnerError> {
        let mut guard = self.inner.write().await;

        let Some(existing_workflow) = guard
            .tickets
            .get(&(org_id.clone(), ticket_id.clone()))
            .map(|t| t.workflow.clone())
        else {
            return Ok(false);
        };

        if let Some(Some(ref agent_id)) = mutation.assign_agent
            && !guard
                .roster
                .agent(agent_id)
                .is_some_and(|a| a.org_id() == org_id)
        {
            return Err(OwnerError::BadRequest(
                "assigned agent does not exist in organization",
            ));
        }

        let linked_gates: Vec<ReviewGate> = if mutation.workflow.targets_done() {
            let mut gates: Vec<ReviewGate> = guard
                .review_gates
                .values()
                .filter(|(g_org, t_id, _)| g_org == org_id && t_id.as_ref() == Some(ticket_id))
                .map(|(_, _, gate)| gate.clone())
                .collect();
            gates.sort_by(|a, b| {
                (a.pr().repository().as_str(), a.pr().number())
                    .cmp(&(b.pr().repository().as_str(), b.pr().number()))
            });
            gates
        } else {
            Vec::new()
        };

        let next_workflow =
            resolve_locked_workflow(&existing_workflow, &mutation.workflow, &linked_gates)?;

        // All validations succeeded under the single write lock; apply all field updates together.
        let ticket = guard
            .tickets
            .get_mut(&(org_id.clone(), ticket_id.clone()))
            .ok_or(OwnerError::Internal)?;
        if let Some(ref title) = mutation.title {
            ticket.title = title.clone();
        }
        if let Some(ref description) = mutation.description {
            ticket.description = description.clone();
        }
        if let Some(ref assign) = mutation.assign_agent {
            ticket.assigned_agent_id = assign.clone();
        }
        ticket.workflow = next_workflow;
        ticket.updated_at = Utc::now();
        Ok(true)
    }

    async fn list_active_execution_runs_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ExecutionRunRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut runs: Vec<ExecutionRunRecord> = guard
            .executions
            .values()
            .filter(|e| e.record.org_id() == org_id && e.record.outcome().holds_ownership_lock())
            .cloned()
            .collect();
        runs.sort_by(|a, b| {
            b.started_at
                .cmp(&a.started_at)
                .then_with(|| b.record.execution_id().cmp(a.record.execution_id()))
        });
        Ok(runs)
    }

    async fn list_execution_runs_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<ExecutionRunRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut runs: Vec<ExecutionRunRecord> = guard
            .executions
            .values()
            .filter(|e| e.record.org_id() == org_id && e.record.ticket_id() == ticket_id)
            .cloned()
            .collect();
        runs.sort_by(|a, b| {
            b.started_at
                .cmp(&a.started_at)
                .then_with(|| b.record.execution_id().cmp(a.record.execution_id()))
        });
        Ok(runs)
    }

    async fn list_stop_controls(
        &self,
        org_id: &OrgId,
    ) -> Result<PersistedStopControls, OwnerError> {
        let guard = self.inner.read().await;
        let mut controls = PersistedStopControls::default();
        for ((g_org, goal_id), ctrl) in &guard.goal_stops {
            if g_org == org_id {
                controls.goals.push((goal_id.clone(), ctrl.clone()));
            }
        }
        for ((t_org, ticket_id), ctrl) in &guard.ticket_stops {
            if t_org == org_id {
                controls.tickets.push((ticket_id.clone(), ctrl.clone()));
            }
        }
        controls.goals.sort_by(|a, b| a.0.cmp(&b.0));
        controls.tickets.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(controls)
    }

    async fn set_ticket_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        control: &StopControl,
    ) -> Result<u64, OwnerError> {
        if control.scope() != StopScope::Ticket {
            return Err(OwnerError::BadRequest("expected ticket stop scope"));
        }
        let mut guard = self.inner.write().await;
        let Some(root_ticket) = guard.tickets.get(&(org_id.clone(), ticket_id.clone())) else {
            return Err(OwnerError::NotFound("ticket not found"));
        };
        let goal_id = root_ticket.goal_id.clone();

        // Collect durable descendant ticket subtree.
        let mut subtree: HashSet<TicketId> = HashSet::new();
        subtree.insert(ticket_id.clone());
        loop {
            let mut added = false;
            for ticket in guard.tickets.values() {
                if &ticket.org_id == org_id
                    && ticket.goal_id == goal_id
                    && !subtree.contains(&ticket.id)
                    && ticket
                        .parent_ticket_id
                        .as_ref()
                        .is_some_and(|p| subtree.contains(p))
                {
                    subtree.insert(ticket.id.clone());
                    added = true;
                }
            }
            if !added {
                break;
            }
        }

        guard
            .ticket_stops
            .insert((org_id.clone(), ticket_id.clone()), control.clone());

        let now = Utc::now();
        let mut affected = 0u64;
        for run in guard.executions.values_mut() {
            if run.record.org_id() == org_id
                && run.record.goal_id() == &goal_id
                && (subtree.contains(run.record.ticket_id())
                    || run
                        .record
                        .ancestor_ticket_ids()
                        .iter()
                        .any(|a| a == ticket_id))
                && run.record.outcome().holds_ownership_lock()
            {
                let next_outcome = if run.record.outcome() == ExecutionOutcome::Running {
                    ExecutionOutcome::Cancelling
                } else {
                    run.record.outcome()
                };
                let next_stop = match run.record.stop_requested() {
                    Some(StopScope::Goal) => Some(StopScope::Goal),
                    _ => Some(StopScope::Ticket),
                };
                run.record = ExecutionRecord::from_persisted(
                    run.record.execution_id().clone(),
                    run.record.org_id().clone(),
                    run.record.goal_id().clone(),
                    run.record.ticket_id().clone(),
                    run.record.ancestor_ticket_ids().to_vec(),
                    run.record.agent_id().clone(),
                    run.record.host_id().cloned(),
                    next_outcome,
                    next_stop,
                    run.record.hold_reason().map(str::to_string),
                    run.record.reconciliation_note().map(str::to_string),
                )
                .map_err(|_| OwnerError::Internal)?;
                run.updated_at = now;
                affected += 1;
            }
        }

        Ok(affected)
    }

    async fn list_pending_decision_cards(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<DecisionCard>, OwnerError> {
        let guard = self.inner.read().await;
        let mut cards: Vec<DecisionCard> = guard
            .decision_cards
            .values()
            .filter(|c| c.org_id() == org_id && c.resolution().is_none())
            .cloned()
            .collect();
        cards.sort_by(|a, b| a.id().cmp(b.id()));
        Ok(cards)
    }

    async fn list_pending_questions(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<PendingQuestionRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut questions: Vec<PendingQuestionRecord> = guard
            .pending_questions
            .values()
            .filter(|q| &q.org_id == org_id && q.status == PendingQuestionStatus::Pending)
            .cloned()
            .collect();
        questions.sort_by(|a, b| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
        Ok(questions)
    }

    async fn list_questions_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<PendingQuestionRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut questions: Vec<PendingQuestionRecord> = guard
            .pending_questions
            .values()
            .filter(|q| &q.org_id == org_id && q.ticket_id.as_ref() == Some(ticket_id))
            .cloned()
            .collect();
        questions.sort_by(|a, b| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
        Ok(questions)
    }

    async fn list_review_gates_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<ReviewGate>, OwnerError> {
        let guard = self.inner.read().await;
        let mut gates: Vec<ReviewGate> = guard
            .review_gates
            .values()
            .filter(|(g_org, t_id, _)| g_org == org_id && t_id.as_ref() == Some(ticket_id))
            .map(|(_, _, gate)| gate.clone())
            .collect();
        gates.sort_by(|a, b| {
            (a.pr().repository().as_str(), a.pr().number())
                .cmp(&(b.pr().repository().as_str(), b.pr().number()))
        });
        Ok(gates)
    }

    async fn list_saved_views_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<SavedViewRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut views: Vec<SavedViewRecord> = guard
            .saved_views
            .values()
            .filter(|v| &v.org_id == org_id)
            .cloned()
            .collect();
        views.sort_by(|a, b| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
        Ok(views)
    }

    async fn create_saved_view(&self, view: &SavedViewRecord) -> Result<(), OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (view.org_id.clone(), view.id.clone());
        if guard.saved_views.contains_key(&key) {
            return Err(OwnerError::Conflict("saved view identifier already exists"));
        }
        guard.saved_views.insert(key, view.clone());
        Ok(())
    }

    async fn delete_saved_view(&self, org_id: &OrgId, view_id: &str) -> Result<bool, OwnerError> {
        let mut guard = self.inner.write().await;
        Ok(guard
            .saved_views
            .remove(&(org_id.clone(), view_id.to_string()))
            .is_some())
    }

    async fn get_project_policy(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectPolicy>, OwnerError> {
        let guard = self.inner.read().await;
        Ok(guard
            .project_policies
            .get(&(org_id.clone(), project_id.clone()))
            .cloned())
    }
}
