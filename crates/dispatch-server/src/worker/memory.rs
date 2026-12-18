//! In-memory [`WorkerBackend`] implementation for local development and integration tests.

use std::collections::{HashMap, HashSet, VecDeque};
use std::fmt;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{
    Agent, AgentId, DecisionCard, DecisionCardId, ExecutionId, ExecutionRecord, GitCommitSha,
    OrgId, OrgRoster, Organization, ProductId, ProductPolicy, ProductStatus, ProjectGuardrails,
    ProjectId, ProjectScope, ProjectUsage, PullRequestRef, RepoIdentifier, ReviewGate, RosterError,
    StopControl, StopScope, SubtaskScope, Team, TicketId,
};
use tokio::sync::RwLock;

use crate::db::{
    ArtifactReference, PendingQuestionRecord, PendingQuestionStatus, PersistedStopControls,
    ProjectRecord, TicketRecord,
};

use super::backend::{
    ActiveExecutionSnapshot, StoredReviewGate, WorkerBackend, WorkerProgressEntry,
};
use super::{REVIEW_GATE_CONFLICT_MSG, WorkerError};

/// Maximum number of progress `idempotency_key` entries retained per organization in memory.
const MAX_PROGRESS_IDEMPOTENCY_KEYS_PER_ORG: usize = 4_096;

#[derive(Default)]
struct OrgProgressIdempotency {
    keys: HashSet<(TicketId, String)>,
    order: VecDeque<(TicketId, String)>,
}

impl OrgProgressIdempotency {
    fn contains(&self, ticket_id: &TicketId, key: &str) -> bool {
        self.keys.contains(&(ticket_id.clone(), key.to_string()))
    }

    fn insert(&mut self, ticket_id: TicketId, key: String) {
        let item = (ticket_id, key);
        if self.keys.contains(&item) {
            return;
        }
        while self.order.len() >= MAX_PROGRESS_IDEMPOTENCY_KEYS_PER_ORG {
            if let Some(evicted) = self.order.pop_front() {
                self.keys.remove(&evicted);
            }
        }
        self.keys.insert(item.clone());
        self.order.push_back(item);
    }
}

#[derive(Default)]
struct MemoryState {
    roster: OrgRoster,
    product_statuses: HashMap<(OrgId, ProductId), ProductStatus>,
    product_policies: HashMap<(OrgId, ProductId), ProductPolicy>,
    projects: HashMap<(OrgId, ProjectId), ProjectRecord>,
    project_scopes: HashMap<(OrgId, ProjectId), ProjectScope>,
    project_guardrails: HashMap<(OrgId, ProjectId), ProjectGuardrails>,
    tickets: HashMap<(OrgId, TicketId), TicketRecord>,
    subtask_scopes: HashMap<(OrgId, TicketId), SubtaskScope>,
    executions: HashMap<(OrgId, ExecutionId), ActiveExecutionSnapshot>,
    project_stops: HashMap<(OrgId, ProjectId), StopControl>,
    ticket_stops: HashMap<(OrgId, TicketId), StopControl>,
    decision_cards: HashMap<(OrgId, DecisionCardId), DecisionCard>,
    pending_questions: HashMap<(OrgId, String), PendingQuestionRecord>,
    progress_entries: Vec<WorkerProgressEntry>,
    progress_idempotency: HashMap<OrgId, OrgProgressIdempotency>,
    artifacts: HashMap<(OrgId, String), ArtifactReference>,
    review_gates: HashMap<(RepoIdentifier, i64), (OrgId, Option<TicketId>, ReviewGate)>,
}

/// Reference in-memory [`WorkerBackend`] used by `AppState::new` and offline test harnesses.
#[derive(Default)]
pub struct InMemoryWorkerBackend {
    inner: RwLock<MemoryState>,
}

impl fmt::Debug for InMemoryWorkerBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("InMemoryWorkerBackend")
            .finish_non_exhaustive()
    }
}

impl InMemoryWorkerBackend {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn seed_organization(&self, org: Organization) -> Result<(), RosterError> {
        self.inner.write().await.roster.register_organization(org)
    }

    pub async fn seed_team(&self, team: Team) -> Result<(), RosterError> {
        self.inner.write().await.roster.register_team(team)
    }

    pub async fn seed_agent(&self, agent: Agent) -> Result<(), RosterError> {
        self.inner.write().await.roster.register_agent(agent)
    }

    pub async fn seed_product_policy(&self, policy: ProductPolicy) {
        let mut guard = self.inner.write().await;
        let key = (policy.org_id.clone(), policy.product_id.clone());
        guard
            .product_statuses
            .entry(key.clone())
            .or_insert(ProductStatus::Active);
        guard.product_policies.insert(key, policy);
    }

    pub async fn set_product_status(
        &self,
        org_id: OrgId,
        product_id: ProductId,
        status: ProductStatus,
    ) {
        self.inner
            .write()
            .await
            .product_statuses
            .insert((org_id, product_id), status);
    }

    pub async fn seed_project(&self, project: ProjectRecord) {
        self.inner
            .write()
            .await
            .projects
            .insert((project.org_id.clone(), project.id.clone()), project);
    }

    pub async fn seed_project_guardrails(
        &self,
        org_id: OrgId,
        project_id: ProjectId,
        guardrails: ProjectGuardrails,
    ) {
        self.inner
            .write()
            .await
            .project_guardrails
            .insert((org_id, project_id), guardrails);
    }

    pub async fn seed_project_scope(&self, scope: ProjectScope) {
        self.inner
            .write()
            .await
            .project_scopes
            .insert((scope.org_id().clone(), scope.project_id().clone()), scope);
    }

    pub async fn seed_ticket(&self, ticket: TicketRecord) {
        self.inner
            .write()
            .await
            .tickets
            .insert((ticket.org_id.clone(), ticket.id.clone()), ticket);
    }

    pub async fn seed_subtask_scope(&self, scope: SubtaskScope) {
        self.inner
            .write()
            .await
            .subtask_scopes
            .insert((scope.org_id().clone(), scope.ticket_id().clone()), scope);
    }

    pub async fn seed_execution(&self, record: ExecutionRecord, started_at: DateTime<Utc>) {
        let key = (record.org_id().clone(), record.execution_id().clone());
        self.inner.write().await.executions.insert(
            key,
            ActiveExecutionSnapshot {
                record,
                started_at,
                reported_elapsed_secs: 0,
            },
        );
    }

    /// Updates an existing execution snapshot in place while preserving `started_at` and
    /// `reported_elapsed_secs`, or inserts a new snapshot when absent.
    pub async fn update_execution_record(
        &self,
        record: ExecutionRecord,
        fallback_started_at: DateTime<Utc>,
    ) {
        let key = (record.org_id().clone(), record.execution_id().clone());
        let mut guard = self.inner.write().await;
        if let Some(existing) = guard.executions.get_mut(&key) {
            existing.record = record;
        } else {
            guard.executions.insert(
                key,
                ActiveExecutionSnapshot {
                    record,
                    started_at: fallback_started_at,
                    reported_elapsed_secs: 0,
                },
            );
        }
    }

    pub async fn set_project_stop(
        &self,
        org_id: OrgId,
        project_id: ProjectId,
        control: StopControl,
    ) -> Result<(), WorkerError> {
        if control.scope() != StopScope::Project {
            return Err(WorkerError::BadRequest("expected project stop scope"));
        }
        self.inner
            .write()
            .await
            .project_stops
            .insert((org_id, project_id), control);
        Ok(())
    }

    pub async fn clear_project_stop(&self, org_id: &OrgId, project_id: &ProjectId) -> bool {
        self.inner
            .write()
            .await
            .project_stops
            .remove(&(org_id.clone(), project_id.clone()))
            .is_some()
    }

    pub async fn set_ticket_stop(
        &self,
        org_id: OrgId,
        ticket_id: TicketId,
        control: StopControl,
    ) -> Result<(), WorkerError> {
        if control.scope() != StopScope::Ticket {
            return Err(WorkerError::BadRequest("expected ticket stop scope"));
        }
        self.inner
            .write()
            .await
            .ticket_stops
            .insert((org_id, ticket_id), control);
        Ok(())
    }

    pub async fn clear_ticket_stop(&self, org_id: &OrgId, ticket_id: &TicketId) -> bool {
        self.inner
            .write()
            .await
            .ticket_stops
            .remove(&(org_id.clone(), ticket_id.clone()))
            .is_some()
    }

    /// Test/inspection helper returning all recorded progress entries.
    pub async fn progress_entries(&self) -> Vec<WorkerProgressEntry> {
        self.inner.read().await.progress_entries.clone()
    }

    /// Test/inspection helper returning persisted decision cards for an organization.
    pub async fn decision_cards(&self, org_id: &OrgId) -> Vec<DecisionCard> {
        self.inner
            .read()
            .await
            .decision_cards
            .iter()
            .filter(|((oid, _), _)| oid == org_id)
            .map(|(_, card)| card.clone())
            .collect()
    }

    /// Test/inspection helper seeding a review gate with an explicit optional ticket binding.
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

    /// Test/inspection helper returning persisted artifact references for an organization.
    pub async fn artifact_references(&self, org_id: &OrgId) -> Vec<ArtifactReference> {
        self.inner
            .read()
            .await
            .artifacts
            .iter()
            .filter(|((oid, _), _)| oid == org_id)
            .map(|(_, art)| art.clone())
            .collect()
    }
}

#[async_trait]
impl WorkerBackend for InMemoryWorkerBackend {
    async fn get_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<Agent>, WorkerError> {
        let guard = self.inner.read().await;
        Ok(guard
            .roster
            .agent(agent_id)
            .filter(|agent| agent.org_id() == org_id)
            .cloned())
    }

    async fn load_org_roster(&self, org_id: &OrgId) -> Result<OrgRoster, WorkerError> {
        let guard = self.inner.read().await;
        let Some(org) = guard.roster.organization(org_id).cloned() else {
            return Err(WorkerError::NotFound);
        };
        let mut scoped = OrgRoster::new();
        scoped
            .register_organization(org)
            .map_err(|_| WorkerError::Internal)?;

        let mut seen_teams = std::collections::BTreeSet::new();
        let mut agents_in_org = Vec::new();
        for agent in guard.roster.agents() {
            if agent.org_id() == org_id {
                if seen_teams.insert(agent.team_id().clone())
                    && let Some(team) = guard.roster.team(agent.team_id())
                {
                    scoped
                        .register_team(team.clone())
                        .map_err(|_| WorkerError::Internal)?;
                }
                agents_in_org.push(agent.clone());
            }
        }

        // Insert agents without manager links first so ordering never fails, then attach managers.
        let mut pending_managers = Vec::new();
        for agent in agents_in_org {
            let id = agent.id().clone();
            let manager = agent.reports_to().cloned();
            let base = match agent.host_id() {
                Some(host) => Agent::new_with_host(
                    agent.id().clone(),
                    agent.org_id().clone(),
                    agent.team_id().clone(),
                    agent.name(),
                    agent.role(),
                    agent.runtime(),
                    host.clone(),
                ),
                None => Agent::new(
                    agent.id().clone(),
                    agent.org_id().clone(),
                    agent.team_id().clone(),
                    agent.name(),
                    agent.role(),
                    agent.runtime(),
                ),
            }
            .map_err(|_| WorkerError::Internal)?
            .with_credentials(agent.credential_grants().iter().cloned())
            .with_permissions(agent.execution_permissions().iter().copied())
            .with_status(agent.status());

            scoped
                .register_agent(base)
                .map_err(|_| WorkerError::Internal)?;
            if let Some(mgr) = manager {
                pending_managers.push((id, mgr));
            }
        }
        for (agent_id, manager_id) in pending_managers {
            scoped
                .set_manager(&agent_id, Some(manager_id))
                .map_err(|_| WorkerError::Internal)?;
        }
        Ok(scoped)
    }

    async fn get_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<TicketRecord>, WorkerError> {
        Ok(self
            .inner
            .read()
            .await
            .tickets
            .get(&(org_id.clone(), ticket_id.clone()))
            .cloned())
    }

    async fn get_project(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectRecord>, WorkerError> {
        Ok(self
            .inner
            .read()
            .await
            .projects
            .get(&(org_id.clone(), project_id.clone()))
            .cloned())
    }

    async fn get_project_guardrails(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectGuardrails>, WorkerError> {
        Ok(self
            .inner
            .read()
            .await
            .project_guardrails
            .get(&(org_id.clone(), project_id.clone()))
            .copied())
    }

    async fn get_product_policy(
        &self,
        org_id: &OrgId,
        product_id: &ProductId,
    ) -> Result<Option<ProductPolicy>, WorkerError> {
        Ok(self
            .inner
            .read()
            .await
            .product_policies
            .get(&(org_id.clone(), product_id.clone()))
            .cloned())
    }

    async fn get_project_scope(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectScope>, WorkerError> {
        Ok(self
            .inner
            .read()
            .await
            .project_scopes
            .get(&(org_id.clone(), project_id.clone()))
            .cloned())
    }

    async fn get_subtask_scope(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<SubtaskScope>, WorkerError> {
        Ok(self
            .inner
            .read()
            .await
            .subtask_scopes
            .get(&(org_id.clone(), ticket_id.clone()))
            .cloned())
    }

    async fn get_active_execution_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<ActiveExecutionSnapshot>, WorkerError> {
        let guard = self.inner.read().await;
        Ok(guard
            .executions
            .values()
            .find(|snap| {
                snap.record.org_id() == org_id
                    && snap.record.ticket_id() == ticket_id
                    && snap.record.outcome().holds_ownership_lock()
            })
            .cloned())
    }

    async fn list_stop_controls(
        &self,
        org_id: &OrgId,
    ) -> Result<PersistedStopControls, WorkerError> {
        let guard = self.inner.read().await;
        let mut projects: Vec<_> = guard
            .project_stops
            .iter()
            .filter(|((oid, _), _)| oid == org_id)
            .map(|((_, gid), ctrl)| (gid.clone(), ctrl.clone()))
            .collect();
        projects.sort_by(|a, b| a.0.cmp(&b.0));

        let mut tickets: Vec<_> = guard
            .ticket_stops
            .iter()
            .filter(|((oid, _), _)| oid == org_id)
            .map(|((_, tid), ctrl)| (tid.clone(), ctrl.clone()))
            .collect();
        tickets.sort_by(|a, b| a.0.cmp(&b.0));

        Ok(PersistedStopControls { projects, tickets })
    }

    async fn list_pending_questions_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<PendingQuestionRecord>, WorkerError> {
        let guard = self.inner.read().await;
        let mut items: Vec<_> = guard
            .pending_questions
            .values()
            .filter(|q| {
                &q.org_id == org_id
                    && q.ticket_id.as_ref() == Some(ticket_id)
                    && q.status == PendingQuestionStatus::Pending
            })
            .cloned()
            .collect();
        items.sort_by(|a, b| a.created_at.cmp(&b.created_at).then(a.id.cmp(&b.id)));
        Ok(items)
    }

    async fn record_progress(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
        entry: WorkerProgressEntry,
    ) -> Result<ProjectUsage, WorkerError> {
        let mut guard = self.inner.write().await;
        if let Some(ref key) = entry.idempotency_key
            && guard
                .progress_idempotency
                .get(org_id)
                .is_some_and(|bucket| bucket.contains(&entry.ticket_id, key))
        {
            let Some(project) = guard.projects.get(&(org_id.clone(), project_id.clone())) else {
                return Err(WorkerError::NotFound);
            };
            return Ok(project.usage);
        }
        let Some(project) = guard
            .projects
            .get_mut(&(org_id.clone(), project_id.clone()))
        else {
            return Err(WorkerError::NotFound);
        };
        if entry.elapsed_secs_delta > 0 {
            project.usage.active_secs = project
                .usage
                .active_secs
                .checked_add(entry.elapsed_secs_delta)
                .ok_or(WorkerError::BadRequest(
                    "elapsed_secs_delta overflows project usage",
                ))?;
            project.updated_at = entry.recorded_at;
        }
        let updated_usage = project.usage;

        if let Some(ref exec_id) = entry.execution_id
            && let Some(snap) = guard.executions.get_mut(&(org_id.clone(), exec_id.clone()))
        {
            snap.reported_elapsed_secs = snap
                .reported_elapsed_secs
                .saturating_add(entry.elapsed_secs_delta);
        }
        if let Some(ref key) = entry.idempotency_key {
            guard
                .progress_idempotency
                .entry(org_id.clone())
                .or_default()
                .insert(entry.ticket_id.clone(), key.clone());
        }
        guard.progress_entries.push(entry);
        Ok(updated_usage)
    }

    async fn create_decision_card_and_question(
        &self,
        card: &DecisionCard,
        question: &PendingQuestionRecord,
    ) -> Result<(), WorkerError> {
        let mut guard = self.inner.write().await;
        if question.org_id != *card.org_id() || question.product_id != *card.product_id() {
            return Err(WorkerError::ScopeViolation(
                "question org/product does not match decision card",
            ));
        }
        let product_key = (card.org_id().clone(), card.product_id().clone());
        let product_status = guard
            .product_statuses
            .get(&product_key)
            .copied()
            .or_else(|| {
                guard
                    .product_policies
                    .contains_key(&product_key)
                    .then_some(ProductStatus::Active)
            })
            .ok_or(WorkerError::ScopeViolation(
                "product does not exist for decision card",
            ))?;
        if product_status == ProductStatus::Archived {
            return Err(WorkerError::ScopeViolation(
                "cannot create decision cards under an archived product",
            ));
        }
        let card_key = (card.org_id().clone(), card.id().clone());
        let q_key = (question.org_id.clone(), question.id.clone());
        if guard.decision_cards.contains_key(&card_key)
            || guard.pending_questions.contains_key(&q_key)
        {
            return Err(WorkerError::Conflict("duplicate decision card or question"));
        }
        guard.decision_cards.insert(card_key, card.clone());
        guard.pending_questions.insert(q_key, question.clone());
        Ok(())
    }

    async fn create_child_ticket(
        &self,
        ticket: &TicketRecord,
        parent_subtask_scope_to_materialize: Option<&SubtaskScope>,
        child_subtask_scope: Option<&SubtaskScope>,
    ) -> Result<(), WorkerError> {
        let mut guard = self.inner.write().await;
        let product_key = (ticket.org_id.clone(), ticket.product_id.clone());
        let product_status = guard
            .product_statuses
            .get(&product_key)
            .copied()
            .or_else(|| {
                guard
                    .product_policies
                    .contains_key(&product_key)
                    .then_some(ProductStatus::Active)
            })
            .ok_or(WorkerError::ScopeViolation(
                "product does not exist for child ticket",
            ))?;
        if product_status == ProductStatus::Archived {
            return Err(WorkerError::ScopeViolation(
                "cannot create child tickets under an archived product",
            ));
        }

        let key = (ticket.org_id.clone(), ticket.id.clone());
        if guard.tickets.contains_key(&key) {
            return Err(WorkerError::Conflict("child ticket already exists"));
        }

        // Re-validate project and parent narrowing under the write lock and never overwrite an
        // existing parent scope (mirroring PostgreSQL `FOR SHARE` + `ON CONFLICT DO NOTHING`).
        if parent_subtask_scope_to_materialize.is_some() || child_subtask_scope.is_some() {
            let project_key = (ticket.org_id.clone(), ticket.project_id.clone());
            let authoritative_project =
                guard
                    .project_scopes
                    .get(&project_key)
                    .ok_or(WorkerError::ScopeViolation(
                        "project scope does not exist for child ticket",
                    ))?;
            if let Some(parent_scope) = parent_subtask_scope_to_materialize {
                parent_scope
                    .scope()
                    .validate_narrowing(authoritative_project.scope())
                    .map_err(|_| {
                        WorkerError::ScopeViolation(
                            "parent subtask scope widens beyond authoritative project scope",
                        )
                    })?;
            }
            if let Some(child_scope) = child_subtask_scope {
                child_scope
                    .scope()
                    .validate_narrowing(authoritative_project.scope())
                    .map_err(|_| {
                        WorkerError::ScopeViolation(
                            "child ticket scope widens beyond authoritative project scope",
                        )
                    })?;
                if let Some(parent_id) = ticket.parent_ticket_id.as_ref() {
                    let parent_key = (ticket.org_id.clone(), parent_id.clone());
                    if let Some(existing_parent) = guard.subtask_scopes.get(&parent_key) {
                        existing_parent
                            .scope()
                            .validate_narrowing(authoritative_project.scope())
                            .map_err(|_| {
                                WorkerError::ScopeViolation(
                                    "authoritative parent subtask scope widens beyond project scope",
                                )
                            })?;
                        child_scope
                            .validate_against_parent(existing_parent)
                            .map_err(|_| {
                                WorkerError::ScopeViolation(
                                    "child ticket scope widens beyond authoritative parent subtask scope",
                                )
                            })?;
                    } else if let Some(parent_scope) = parent_subtask_scope_to_materialize {
                        child_scope
                            .validate_against_parent(parent_scope)
                            .map_err(|_| {
                                WorkerError::ScopeViolation(
                                    "child ticket scope widens beyond parent scope",
                                )
                            })?;
                    } else {
                        return Err(WorkerError::ScopeViolation(
                            "authoritative parent subtask scope not found",
                        ));
                    }
                }
            }
        }

        guard.tickets.insert(key, ticket.clone());
        if let Some(parent_scope) = parent_subtask_scope_to_materialize {
            let parent_key = (
                parent_scope.org_id().clone(),
                parent_scope.ticket_id().clone(),
            );
            guard
                .subtask_scopes
                .entry(parent_key)
                .or_insert_with(|| parent_scope.clone());
        }
        if let Some(child_scope) = child_subtask_scope {
            guard.subtask_scopes.insert(
                (
                    child_scope.org_id().clone(),
                    child_scope.ticket_id().clone(),
                ),
                child_scope.clone(),
            );
        }
        Ok(())
    }

    async fn create_artifact_reference(
        &self,
        artifact: &ArtifactReference,
    ) -> Result<(), WorkerError> {
        let mut guard = self.inner.write().await;
        let key = (artifact.org_id.clone(), artifact.id.clone());
        if guard.artifacts.contains_key(&key) {
            return Err(WorkerError::Conflict("artifact reference already exists"));
        }
        guard.artifacts.insert(key, artifact.clone());
        Ok(())
    }

    async fn get_review_gate(
        &self,
        org_id: &OrgId,
        pr: &PullRequestRef,
    ) -> Result<Option<StoredReviewGate>, WorkerError> {
        let guard = self.inner.read().await;
        let key = (pr.repository().clone(), pr.number());
        let Some((gate_org, ticket_id, gate)) = guard.review_gates.get(&key) else {
            return Ok(None);
        };
        if gate_org != org_id {
            return Err(WorkerError::Conflict(REVIEW_GATE_CONFLICT_MSG));
        }
        Ok(Some(StoredReviewGate {
            gate: gate.clone(),
            ticket_id: ticket_id.clone(),
        }))
    }

    async fn create_review_gate(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        gate: &ReviewGate,
    ) -> Result<(), WorkerError> {
        let mut guard = self.inner.write().await;
        let key = (gate.pr().repository().clone(), gate.pr().number());
        if guard.review_gates.contains_key(&key) {
            return Err(WorkerError::Conflict(REVIEW_GATE_CONFLICT_MSG));
        }
        guard
            .review_gates
            .insert(key, (org_id.clone(), Some(ticket_id.clone()), gate.clone()));
        Ok(())
    }

    async fn advance_review_gate_head(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        pr: &PullRequestRef,
        new_head_sha: GitCommitSha,
    ) -> Result<(ReviewGate, bool), WorkerError> {
        let mut guard = self.inner.write().await;
        let key = (pr.repository().clone(), pr.number());
        let Some((gate_org, bound_ticket, gate)) = guard.review_gates.get_mut(&key) else {
            return Err(WorkerError::NotFound);
        };
        if gate_org != org_id {
            return Err(WorkerError::Conflict(REVIEW_GATE_CONFLICT_MSG));
        }
        if bound_ticket.as_ref() != Some(ticket_id) {
            return Err(WorkerError::Conflict(REVIEW_GATE_CONFLICT_MSG));
        }
        let changed = gate
            .advance_head(new_head_sha)
            .map_err(|_| WorkerError::Conflict("failed to advance pull request head"))?;
        Ok((gate.clone(), changed))
    }
}
