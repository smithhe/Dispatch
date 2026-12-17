//! Deterministic in-memory implementations of [`LinearGraphqlClient`] and [`SyncStore`]
//! for unit and integration testing without a live Linear API or PostgreSQL instance.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, RwLock};

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{
    AgentId, ExecutionError, ExecutionOutcome, ExecutionRecord, OrgId, StopControl, StopScope,
    TeamId, TicketId, TicketKind, TicketStage, TicketWorkflow, WorkflowError,
};

use crate::db::{DbError, LinearTeamStatusMapping, TicketRecord};
use crate::linear_subscriptions::{
    EventSource, LinearSyncError, NormalizedLinearEvent, ResourceKind,
};

use super::LinearBidirectionalError;
use super::graphql::{
    CreateWorkflowStateInput, LinearGraphqlClient, LinearIssueSnapshot, LinearIssueUpdateResult,
    LinearWorkflowState, UpdateLinearIssueInput,
};
use super::outage::BufferedOutboundMutation;
use super::store::{SyncStore, TeamBindingRecord};

/// Deterministic in-memory mock implementation of [`LinearGraphqlClient`] for tests.
#[derive(Debug, Clone, Default)]
pub struct InMemoryLinearGraphqlClient {
    inner: Arc<RwLock<MockLinearState>>,
}

#[derive(Debug, Default)]
struct MockLinearState {
    team_states: HashMap<String, Vec<LinearWorkflowState>>,
    issues: HashMap<String, LinearIssueSnapshot>,
    created_states: Vec<CreateWorkflowStateInput>,
    issue_updates: Vec<UpdateLinearIssueInput>,
    outage_error: Option<String>,
    next_state_seq: u64,
}

impl InMemoryLinearGraphqlClient {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set_team_states(
        &self,
        linear_team_id: impl Into<String>,
        states: Vec<LinearWorkflowState>,
    ) {
        self.inner
            .write()
            .expect("lock mock linear state")
            .team_states
            .insert(linear_team_id.into(), states);
    }

    pub fn upsert_issue(&self, issue: LinearIssueSnapshot) {
        self.inner
            .write()
            .expect("lock mock linear state")
            .issues
            .insert(issue.id.clone(), issue);
    }

    pub fn remove_issue(&self, issue_id: &str) -> Option<LinearIssueSnapshot> {
        self.inner
            .write()
            .expect("lock mock linear state")
            .issues
            .remove(issue_id)
    }

    pub fn get_issue_sync(&self, issue_id: &str) -> Option<LinearIssueSnapshot> {
        self.inner
            .read()
            .expect("lock mock linear state")
            .issues
            .get(issue_id)
            .cloned()
    }

    pub fn set_outage(&self, outage_message: Option<impl Into<String>>) {
        self.inner
            .write()
            .expect("lock mock linear state")
            .outage_error = outage_message.map(Into::into);
    }

    pub fn created_states(&self) -> Vec<CreateWorkflowStateInput> {
        self.inner
            .read()
            .expect("lock mock linear state")
            .created_states
            .clone()
    }

    pub fn recorded_issue_updates(&self) -> Vec<UpdateLinearIssueInput> {
        self.inner
            .read()
            .expect("lock mock linear state")
            .issue_updates
            .clone()
    }
}

#[async_trait]
impl LinearGraphqlClient for InMemoryLinearGraphqlClient {
    async fn list_team_workflow_states(
        &self,
        linear_team_id: &str,
    ) -> Result<Vec<LinearWorkflowState>, LinearBidirectionalError> {
        let state = self.inner.read().expect("lock mock linear state");
        if let Some(err) = &state.outage_error {
            return Err(LinearSyncError::Http(err.clone()).into());
        }
        Ok(state
            .team_states
            .get(linear_team_id)
            .cloned()
            .unwrap_or_default())
    }

    async fn create_workflow_state(
        &self,
        input: CreateWorkflowStateInput,
    ) -> Result<LinearWorkflowState, LinearBidirectionalError> {
        let mut state = self.inner.write().expect("lock mock linear state");
        if let Some(err) = &state.outage_error {
            return Err(LinearSyncError::Http(err.clone()).into());
        }
        state.next_state_seq = state.next_state_seq.saturating_add(1);
        let id = format!("lin-state-created-{}", state.next_state_seq);
        let team_states = state.team_states.entry(input.team_id.clone()).or_default();
        let next_position = team_states
            .iter()
            .map(|s| s.position)
            .fold(0.0_f64, f64::max)
            + 1.0;
        let created = LinearWorkflowState {
            id,
            name: input.name.clone(),
            state_type: input.state_type.clone(),
            position: next_position,
        };
        team_states.push(created.clone());
        state.created_states.push(input);
        Ok(created)
    }

    async fn update_issue(
        &self,
        input: UpdateLinearIssueInput,
    ) -> Result<LinearIssueUpdateResult, LinearBidirectionalError> {
        let mut state = self.inner.write().expect("lock mock linear state");
        if let Some(err) = &state.outage_error {
            return Err(LinearSyncError::Http(err.clone()).into());
        }
        let now = Utc::now();
        let state_meta = input.state_id.as_ref().and_then(|sid| {
            state
                .team_states
                .values()
                .flatten()
                .find(|s| &s.id == sid)
                .cloned()
        });
        if let Some(issue) = state.issues.get_mut(&input.issue_id) {
            if let Some(ref sid) = input.state_id {
                issue.state_id = Some(sid.clone());
                if let Some(meta) = state_meta {
                    issue.state_name = Some(meta.name);
                    issue.state_type = Some(meta.state_type);
                }
            }
            if let Some(ref delegate) = input.delegate_id {
                issue.delegate_id = delegate.clone();
            }
            if let Some(ref assignee) = input.assignee_id {
                issue.assignee_id = assignee.clone();
            }
            if let Some(ref title) = input.title {
                issue.title = Some(title.clone());
            }
            if let Some(ref desc) = input.description {
                issue.description = Some(desc.clone());
            }
            issue.updated_at = now;
        }
        state.issue_updates.push(input.clone());
        Ok(LinearIssueUpdateResult {
            success: true,
            issue_id: input.issue_id,
            state_id: input.state_id,
            updated_at: Some(now),
        })
    }

    async fn get_issue(
        &self,
        linear_issue_id: &str,
    ) -> Result<Option<LinearIssueSnapshot>, LinearBidirectionalError> {
        let state = self.inner.read().expect("lock mock linear state");
        if let Some(err) = &state.outage_error {
            return Err(LinearSyncError::Http(err.clone()).into());
        }
        Ok(state.issues.get(linear_issue_id).cloned())
    }

    async fn fetch_catchup_issues(
        &self,
        since: DateTime<Utc>,
        _limit: usize,
        _max_pages: usize,
    ) -> Result<Vec<NormalizedLinearEvent>, LinearBidirectionalError> {
        let state = self.inner.read().expect("lock mock linear state");
        if let Some(err) = &state.outage_error {
            return Err(LinearSyncError::Http(err.clone()).into());
        }
        let observed_at = Utc::now();
        let mut events: Vec<NormalizedLinearEvent> = state
            .issues
            .values()
            .filter(|issue| issue.updated_at >= since)
            .map(|issue| NormalizedLinearEvent {
                dedupe_key: NormalizedLinearEvent::build_dedupe_key(
                    ResourceKind::Issue,
                    &issue.id,
                    issue.updated_at,
                ),
                resource: ResourceKind::Issue,
                action: "update".to_string(),
                entity_id: issue.id.clone(),
                created_at: None,
                updated_at: issue.updated_at,
                has_server_timestamp: true,
                has_updated_at: true,
                observed_at,
                source: EventSource::CatchUpQuery,
                field_shape: vec![
                    "assignee".to_string(),
                    "delegate".to_string(),
                    "id".to_string(),
                    "state".to_string(),
                    "team".to_string(),
                    "updatedAt".to_string(),
                ],
                issue: Some(issue.to_event_snapshot()),
                comment: None,
                agent_session: None,
            })
            .collect();
        events.sort_by(|a, b| {
            a.updated_at
                .cmp(&b.updated_at)
                .then_with(|| a.dedupe_key.cmp(&b.dedupe_key))
        });
        Ok(events)
    }
}

/// Deterministic in-memory implementation of [`SyncStore`] enforcing the same workflow and
/// stop-control invariants as PostgreSQL.
#[derive(Debug, Clone, Default)]
pub struct InMemorySyncStore {
    inner: Arc<RwLock<InMemoryState>>,
}

#[derive(Debug, Default)]
struct InMemoryState {
    mappings: HashMap<(OrgId, TeamId), Vec<LinearTeamStatusMapping>>,
    team_bindings: HashMap<(OrgId, TeamId), TeamBindingRecord>,
    issue_watermark: Option<DateTime<Utc>>,
    outbox: Vec<(u64, BufferedOutboundMutation)>,
    next_outbox_seq: u64,
    tickets: HashMap<(OrgId, TicketId), TicketRecord>,
    executions: Vec<ExecutionRecord>,
    ticket_stops: HashMap<(OrgId, TicketId), StopControl>,
}

impl InMemorySyncStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn insert_ticket(&self, ticket: TicketRecord) {
        self.inner
            .write()
            .expect("lock in-memory sync store")
            .tickets
            .insert((ticket.org_id.clone(), ticket.id.clone()), ticket);
    }

    pub fn insert_execution(&self, record: ExecutionRecord) {
        self.inner
            .write()
            .expect("lock in-memory sync store")
            .executions
            .push(record);
    }

    pub fn replace_execution(&self, record: ExecutionRecord) {
        let mut state = self.inner.write().expect("lock in-memory sync store");
        if let Some(existing) = state
            .executions
            .iter_mut()
            .find(|r| r.execution_id() == record.execution_id() && r.org_id() == record.org_id())
        {
            *existing = record;
        } else {
            state.executions.push(record);
        }
    }

    pub fn get_ticket_sync(&self, org_id: &OrgId, ticket_id: &TicketId) -> Option<TicketRecord> {
        self.inner
            .read()
            .expect("lock in-memory sync store")
            .tickets
            .get(&(org_id.clone(), ticket_id.clone()))
            .cloned()
    }

    pub fn get_ticket_stop(&self, org_id: &OrgId, ticket_id: &TicketId) -> Option<StopControl> {
        self.inner
            .read()
            .expect("lock in-memory sync store")
            .ticket_stops
            .get(&(org_id.clone(), ticket_id.clone()))
            .cloned()
    }

    pub fn list_executions_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Vec<ExecutionRecord> {
        self.inner
            .read()
            .expect("lock in-memory sync store")
            .executions
            .iter()
            .filter(|run| run.org_id() == org_id && run.ticket_id() == ticket_id)
            .cloned()
            .collect()
    }
}

#[async_trait]
impl SyncStore for InMemorySyncStore {
    async fn replace_team_mappings(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        mappings: &[LinearTeamStatusMapping],
    ) -> Result<(), DbError> {
        let mut seen_stages = HashSet::new();
        let mut seen_linear_ids = HashSet::new();
        for mapping in mappings {
            if &mapping.org_id != org_id || &mapping.team_id != team_id {
                return Err(DbError::Conflict(format!(
                    "mapping team/org mismatch for team `{team_id}`"
                )));
            }
            if !seen_stages.insert(mapping.stage) {
                return Err(DbError::Conflict(format!(
                    "duplicate mapping for stage `{:?}`",
                    mapping.stage
                )));
            }
            if !seen_linear_ids.insert(mapping.linear_state_id.as_str()) {
                return Err(DbError::Conflict(format!(
                    "duplicate linear_state_id `{}` for team `{team_id}`",
                    mapping.linear_state_id
                )));
            }
        }
        let mut state = self.inner.write().expect("lock in-memory sync store");
        state
            .mappings
            .insert((org_id.clone(), team_id.clone()), mappings.to_vec());
        Ok(())
    }

    async fn upsert_mapping(&self, mapping: &LinearTeamStatusMapping) -> Result<(), DbError> {
        let mut state = self.inner.write().expect("lock in-memory sync store");
        let list = state
            .mappings
            .entry((mapping.org_id.clone(), mapping.team_id.clone()))
            .or_default();
        if list
            .iter()
            .any(|m| m.stage != mapping.stage && m.linear_state_id == mapping.linear_state_id)
        {
            return Err(DbError::Conflict(format!(
                "linear_state_id `{}` already mapped to another stage",
                mapping.linear_state_id
            )));
        }
        if let Some(existing) = list.iter_mut().find(|m| m.stage == mapping.stage) {
            *existing = mapping.clone();
        } else {
            list.push(mapping.clone());
        }
        Ok(())
    }

    async fn list_team_mappings(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
    ) -> Result<Vec<LinearTeamStatusMapping>, DbError> {
        let state = self.inner.read().expect("lock in-memory sync store");
        let mut rows = state
            .mappings
            .get(&(org_id.clone(), team_id.clone()))
            .cloned()
            .unwrap_or_default();
        rows.sort_by_key(|m| m.stage.as_str());
        Ok(rows)
    }

    async fn find_mapping_by_stage(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        stage: TicketStage,
    ) -> Result<Option<LinearTeamStatusMapping>, DbError> {
        let state = self.inner.read().expect("lock in-memory sync store");
        Ok(state
            .mappings
            .get(&(org_id.clone(), team_id.clone()))
            .and_then(|rows| rows.iter().find(|m| m.stage == stage).cloned()))
    }

    async fn find_mapping_by_linear_state(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        linear_state_id: &str,
    ) -> Result<Option<LinearTeamStatusMapping>, DbError> {
        let state = self.inner.read().expect("lock in-memory sync store");
        Ok(state
            .mappings
            .get(&(org_id.clone(), team_id.clone()))
            .and_then(|rows| {
                rows.iter()
                    .find(|m| m.linear_state_id == linear_state_id)
                    .cloned()
            }))
    }

    async fn save_team_binding(&self, binding: &TeamBindingRecord) -> Result<(), DbError> {
        let mut state = self.inner.write().expect("lock in-memory sync store");
        if state.team_bindings.values().any(|existing| {
            existing.linear_team_id == binding.linear_team_id
                && (existing.org_id != binding.org_id || existing.team_id != binding.team_id)
        }) {
            return Err(DbError::Conflict(format!(
                "linear_team_id `{}` already bound to another team",
                binding.linear_team_id
            )));
        }
        state.team_bindings.insert(
            (binding.org_id.clone(), binding.team_id.clone()),
            binding.clone(),
        );
        Ok(())
    }

    async fn save_team_enrollment(
        &self,
        binding: &TeamBindingRecord,
        mappings: &[LinearTeamStatusMapping],
    ) -> Result<(), DbError> {
        let mut seen_stages = HashSet::new();
        let mut seen_linear_ids = HashSet::new();
        for mapping in mappings {
            if mapping.org_id != binding.org_id || mapping.team_id != binding.team_id {
                return Err(DbError::Conflict(format!(
                    "mapping team/org mismatch for team `{}`",
                    binding.team_id
                )));
            }
            if !seen_stages.insert(mapping.stage) {
                return Err(DbError::Conflict(format!(
                    "duplicate mapping for stage `{:?}`",
                    mapping.stage
                )));
            }
            if !seen_linear_ids.insert(mapping.linear_state_id.as_str()) {
                return Err(DbError::Conflict(format!(
                    "duplicate linear_state_id `{}` for team `{}`",
                    mapping.linear_state_id, binding.team_id
                )));
            }
        }
        let mut state = self.inner.write().expect("lock in-memory sync store");
        if state.team_bindings.values().any(|existing| {
            existing.linear_team_id == binding.linear_team_id
                && (existing.org_id != binding.org_id || existing.team_id != binding.team_id)
        }) {
            return Err(DbError::Conflict(format!(
                "linear_team_id `{}` already bound to another team",
                binding.linear_team_id
            )));
        }
        state.mappings.insert(
            (binding.org_id.clone(), binding.team_id.clone()),
            mappings.to_vec(),
        );
        state.team_bindings.insert(
            (binding.org_id.clone(), binding.team_id.clone()),
            binding.clone(),
        );
        Ok(())
    }

    async fn list_team_bindings(&self) -> Result<Vec<TeamBindingRecord>, DbError> {
        let state = self.inner.read().expect("lock in-memory sync store");
        let mut bindings: Vec<TeamBindingRecord> = state.team_bindings.values().cloned().collect();
        bindings.sort_by(|a, b| {
            a.org_id
                .as_str()
                .cmp(b.org_id.as_str())
                .then_with(|| a.team_id.as_str().cmp(b.team_id.as_str()))
        });
        Ok(bindings)
    }

    async fn save_issue_watermark(&self, watermark: DateTime<Utc>) -> Result<(), DbError> {
        let mut state = self.inner.write().expect("lock in-memory sync store");
        state.issue_watermark = Some(match state.issue_watermark {
            Some(existing) if existing > watermark => existing,
            _ => watermark,
        });
        Ok(())
    }

    async fn load_issue_watermark(&self) -> Result<Option<DateTime<Utc>>, DbError> {
        Ok(self
            .inner
            .read()
            .expect("lock in-memory sync store")
            .issue_watermark)
    }

    async fn upsert_outage_mutation(
        &self,
        mutation: &BufferedOutboundMutation,
    ) -> Result<(), DbError> {
        let mut state = self.inner.write().expect("lock in-memory sync store");
        if let Some((_, existing)) = state
            .outbox
            .iter_mut()
            .find(|(_, m)| m.org_id == mutation.org_id && m.ticket_id == mutation.ticket_id)
        {
            existing.team_id = mutation.team_id.clone();
            existing.linear_issue_id = mutation.linear_issue_id.clone();
            existing.target_stage = mutation.target_stage;
            existing.target_linear_state_id = mutation.target_linear_state_id.clone();
            if existing.expected_prior_stage.is_none() {
                existing.expected_prior_stage = mutation.expected_prior_stage;
            }
            existing.had_active_execution |= mutation.had_active_execution;
            existing.enqueued_at = mutation.enqueued_at;
            existing.coalesced_count = existing
                .coalesced_count
                .saturating_add(1)
                .max(mutation.coalesced_count);
            return Ok(());
        }
        state.next_outbox_seq = state.next_outbox_seq.saturating_add(1);
        let seq = state.next_outbox_seq;
        state.outbox.push((seq, mutation.clone()));
        Ok(())
    }

    async fn delete_outage_mutation(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<(), DbError> {
        let mut state = self.inner.write().expect("lock in-memory sync store");
        state
            .outbox
            .retain(|(_, m)| &m.org_id != org_id || &m.ticket_id != ticket_id);
        Ok(())
    }

    async fn list_outage_mutations(&self) -> Result<Vec<BufferedOutboundMutation>, DbError> {
        let state = self.inner.read().expect("lock in-memory sync store");
        let mut sorted = state.outbox.clone();
        sorted.sort_by_key(|(seq, _)| *seq);
        Ok(sorted.into_iter().map(|(_, m)| m).collect())
    }

    async fn get_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<TicketRecord>, DbError> {
        Ok(self.get_ticket_sync(org_id, ticket_id))
    }

    async fn get_ticket_by_linear_issue_id(
        &self,
        org_id: &OrgId,
        linear_issue_id: &str,
    ) -> Result<Option<TicketRecord>, DbError> {
        let state = self.inner.read().expect("lock in-memory sync store");
        Ok(state
            .tickets
            .values()
            .find(|ticket| {
                &ticket.org_id == org_id
                    && ticket.linear_issue_id.as_deref() == Some(linear_issue_id)
            })
            .cloned())
    }

    async fn update_ticket_workflow(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        workflow: &TicketWorkflow,
    ) -> Result<bool, DbError> {
        self.apply_ticket_workflow_steps(org_id, ticket_id, std::slice::from_ref(workflow))
            .await
    }

    async fn apply_ticket_workflow_steps(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        steps: &[TicketWorkflow],
    ) -> Result<bool, DbError> {
        let mut state = self.inner.write().expect("lock in-memory sync store");
        let Some(ticket) = state.tickets.get_mut(&(org_id.clone(), ticket_id.clone())) else {
            return Ok(false);
        };
        let Some(final_workflow) = steps.last() else {
            return Ok(true);
        };
        let mut cursor = ticket.workflow.clone();
        for step in steps {
            validate_workflow_transition(ticket_id, &cursor, step)?;
            cursor = step.clone();
        }
        ticket.workflow = final_workflow.clone();
        ticket.updated_at = Utc::now();
        Ok(true)
    }

    async fn apply_ticket_workflow_steps_with_outbox(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        steps: &[TicketWorkflow],
        mutation: &BufferedOutboundMutation,
    ) -> Result<bool, DbError> {
        let mut state = self.inner.write().expect("lock in-memory sync store");
        let Some(ticket) = state.tickets.get(&(org_id.clone(), ticket_id.clone())) else {
            return Ok(false);
        };
        if let Some(final_workflow) = steps.last() {
            let mut cursor = ticket.workflow.clone();
            for step in steps {
                validate_workflow_transition(ticket_id, &cursor, step)?;
                cursor = step.clone();
            }
            if let Some(ticket_mut) = state.tickets.get_mut(&(org_id.clone(), ticket_id.clone())) {
                ticket_mut.workflow = final_workflow.clone();
                ticket_mut.updated_at = Utc::now();
            }
        }
        if let Some((_, existing)) = state
            .outbox
            .iter_mut()
            .find(|(_, m)| m.org_id == mutation.org_id && m.ticket_id == mutation.ticket_id)
        {
            existing.team_id = mutation.team_id.clone();
            existing.linear_issue_id = mutation.linear_issue_id.clone();
            existing.target_stage = mutation.target_stage;
            existing.target_linear_state_id = mutation.target_linear_state_id.clone();
            if existing.expected_prior_stage.is_none() {
                existing.expected_prior_stage = mutation.expected_prior_stage;
            }
            existing.had_active_execution |= mutation.had_active_execution;
            existing.enqueued_at = mutation.enqueued_at;
            existing.coalesced_count = existing
                .coalesced_count
                .saturating_add(1)
                .max(mutation.coalesced_count);
        } else {
            state.next_outbox_seq = state.next_outbox_seq.saturating_add(1);
            let seq = state.next_outbox_seq;
            state.outbox.push((seq, mutation.clone()));
        }
        Ok(true)
    }

    async fn update_ticket_metadata(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        title: Option<&str>,
        description: Option<&str>,
    ) -> Result<bool, DbError> {
        if let Some(t) = title
            && t.trim().is_empty()
        {
            return Err(DbError::Conflict(
                "ticket title must not be empty".to_string(),
            ));
        }
        let mut state = self.inner.write().expect("lock in-memory sync store");
        let Some(ticket) = state.tickets.get_mut(&(org_id.clone(), ticket_id.clone())) else {
            return Ok(false);
        };
        if let Some(t) = title {
            ticket.title = t.to_string();
        }
        if let Some(d) = description {
            ticket.description = d.to_string();
        }
        ticket.updated_at = Utc::now();
        Ok(true)
    }

    async fn assign_ticket_agent(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        agent_id: Option<&AgentId>,
    ) -> Result<bool, DbError> {
        let mut state = self.inner.write().expect("lock in-memory sync store");
        let Some(ticket) = state.tickets.get_mut(&(org_id.clone(), ticket_id.clone())) else {
            return Ok(false);
        };
        ticket.assigned_agent_id = agent_id.cloned();
        ticket.updated_at = Utc::now();
        Ok(true)
    }

    async fn has_active_execution(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<bool, DbError> {
        let state = self.inner.read().expect("lock in-memory sync store");
        let mut subtree: HashSet<TicketId> = HashSet::from([ticket_id.clone()]);
        loop {
            let mut added = false;
            for ticket in state.tickets.values() {
                if &ticket.org_id == org_id
                    && ticket
                        .parent_ticket_id
                        .as_ref()
                        .is_some_and(|parent| subtree.contains(parent))
                    && subtree.insert(ticket.id.clone())
                {
                    added = true;
                }
            }
            if !added {
                break;
            }
        }
        Ok(state.executions.iter().any(|run| {
            run.org_id() == org_id
                && run.outcome().holds_ownership_lock()
                && (subtree.contains(run.ticket_id())
                    || run.ancestor_ticket_ids().contains(ticket_id))
        }))
    }

    async fn set_ticket_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        control: &StopControl,
    ) -> Result<u64, DbError> {
        if control.scope() != StopScope::Ticket {
            return Err(ExecutionError::InvalidStopScope {
                expected: StopScope::Ticket,
                actual: control.scope(),
            }
            .into());
        }
        let mut state = self.inner.write().expect("lock in-memory sync store");
        if !state
            .tickets
            .contains_key(&(org_id.clone(), ticket_id.clone()))
        {
            return Err(DbError::NotFound {
                entity: "ticket",
                id: ticket_id.to_string(),
            });
        }

        let mut subtree: HashSet<TicketId> = HashSet::from([ticket_id.clone()]);
        loop {
            let mut added = false;
            for ticket in state.tickets.values() {
                if &ticket.org_id == org_id
                    && ticket
                        .parent_ticket_id
                        .as_ref()
                        .is_some_and(|parent| subtree.contains(parent))
                    && subtree.insert(ticket.id.clone())
                {
                    added = true;
                }
            }
            if !added {
                break;
            }
        }

        state
            .ticket_stops
            .insert((org_id.clone(), ticket_id.clone()), control.clone());

        let mut affected = 0_u64;
        for run in &mut state.executions {
            if run.org_id() == org_id
                && run.outcome().holds_ownership_lock()
                && (subtree.contains(run.ticket_id())
                    || run.ancestor_ticket_ids().contains(ticket_id))
            {
                let next_outcome = if run.outcome() == ExecutionOutcome::Running {
                    ExecutionOutcome::Cancelling
                } else {
                    run.outcome()
                };
                let next_stop = run.stop_requested().or(Some(StopScope::Ticket));
                *run = ExecutionRecord::from_persisted(
                    run.execution_id().clone(),
                    run.org_id().clone(),
                    run.project_id().clone(),
                    run.ticket_id().clone(),
                    run.ancestor_ticket_ids().to_vec(),
                    run.agent_id().clone(),
                    run.host_id().cloned(),
                    next_outcome,
                    next_stop,
                    run.hold_reason().map(str::to_string),
                    run.reconciliation_note().map(str::to_string),
                )?;
                affected = affected.saturating_add(1);
            }
        }
        Ok(affected)
    }
}

fn validate_workflow_transition(
    ticket_id: &TicketId,
    existing: &TicketWorkflow,
    next: &TicketWorkflow,
) -> Result<(), DbError> {
    if existing.kind() != next.kind() {
        return Err(DbError::Conflict(format!(
            "ticket `{ticket_id}` kind is immutable"
        )));
    }
    if existing == next {
        return Ok(());
    }
    if existing.stage() == TicketStage::Done {
        return Err(WorkflowError::InvalidTransition {
            from: TicketStage::Done,
            to: next.stage(),
        }
        .into());
    }
    if existing.stage() == TicketStage::Blocked {
        let prior = existing
            .blocker()
            .map(|b| b.prior_stage)
            .ok_or(WorkflowError::NotBlocked)?;
        if next.stage() == TicketStage::Blocked {
            return Err(WorkflowError::AlreadyBlocked.into());
        }
        if next.stage() != prior {
            return Err(WorkflowError::MustUnblockFirst.into());
        }
        return Ok(());
    }
    if next.stage() == TicketStage::Blocked {
        let blocker = next
            .blocker()
            .ok_or(WorkflowError::BlockedRequiresMetadata)?;
        if blocker.prior_stage != existing.stage() {
            return Err(WorkflowError::InvalidPriorStage.into());
        }
        return Ok(());
    }
    if next.stage() == TicketStage::Done {
        let valid_stage = match existing.kind() {
            TicketKind::Code => existing.stage() == TicketStage::InReview,
            TicketKind::NonCode => matches!(
                existing.stage(),
                TicketStage::InProgress | TicketStage::InReview
            ),
        };
        if !valid_stage {
            return Err(WorkflowError::InvalidCompletionStage {
                stage: existing.stage(),
                kind: existing.kind(),
            }
            .into());
        }
        return Ok(());
    }
    let mut candidate = existing.clone();
    candidate.transition_to(next.stage())?;
    Ok(())
}
