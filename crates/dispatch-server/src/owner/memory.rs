//! In-memory [`OwnerBackend`] implementation for local development and integration tests.

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt;

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use dispatch_core::{
    Agent, AgentId, AgentStatus, COMMS_ROOM_CONTINUE_TURN_INCREMENT, ChatMessageRole,
    ChatMessageStatus, ChatSessionId, ChatSessionStatus, ChatTurnId, ChatTurnStatus,
    CommsMessageSenderKind, CommsRoomKind, CommsRoomStatus, CommsTurnStatus, DecisionActor,
    DecisionCard, DecisionCardId, ExecutionId, ExecutionOutcome, ExecutionRecord, HostId,
    MAX_ACTIVE_COMMS_ROOMS_PER_AGENT, OrgId, OrgRoster, Organization, Product, ProductId,
    ProductPolicy, ProductStatus, ProjectGuardrails, ProjectId, ProjectScope, RepoIdentifier,
    ReviewGate, RoomId, RoomTurnId, RosterError, RuntimeKind, StopControl, StopScope, Team, TeamId,
    TicketId, TicketStage, default_product_name_from_id, slugify_product_name,
    validate_chat_base_ref, validate_chat_message_content, validate_chat_scope_binding,
    validate_chat_session_title, validate_session_autonomy_override,
};
use serde_json::{Value, json};
use tokio::sync::RwLock;

use crate::db::{
    ArtifactReference, ExecutionRunRecord, LinearTeamStatusMapping, PendingQuestionRecord,
    PendingQuestionStatus, PersistedStopControls, ProductRecord, ProjectRecord, ProjectStatus,
    RoutineRecord, SavedViewRecord, TicketRecord,
};

use super::OwnerError;
use super::backend::{
    ActiveChatTurnContext, ActiveCommsTurnContext, AgentChatEventRecord, AgentChatMessageRecord,
    AgentChatRuntimeHandleRecord, AgentChatSessionRecord, AgentChatTurnRecord, AgentConfigMutation,
    AgentHarnessAuthRecord, AgentMetadata, AppendChatEventInput, AppendChatMessageInput,
    AppendCommsEventInput, AppendCommsMessageInput, AppendCommsMessageResult,
    COMMS_ERR_ESCALATION_CARD_MISMATCH, COMMS_ERR_ROOM_CLOSED, COMMS_ERR_ROOM_NOT_ACTIVE,
    ChatHandleUpdate, ChatLeaseRenewal, ChatSessionMutation, ChatTurnEffects,
    ClaimNextChatTurnResult, ClaimNextCommsTurnResult, CloseCommsRoomResult, CommsEventRecord,
    CommsMessageRecord, CommsParticipantRecord, CommsRoomRecord, CommsTurnRecord,
    CompleteChatTurnInput, CompleteChatTurnResult, CompleteCommsTurnInput, ConsumeHostPairingInput,
    CreateAgentQuestionRecord, DecisionCardRecord, DecisionCardResolutionPlan,
    EnqueueChatTurnInput, EnqueueCommsTurnInput, EscalateCommsRoomInput, EscalateCommsRoomResult,
    HostPairingTokenRecord, LinkedEscalationCardResolution, LinkedHostRecord, NewChatSessionInput,
    NewCommsRoomInput, OrgRuntimeModelPolicyRecord, OwnerBackend, ProductMutation,
    ProductPolicyMutation, ResolveDecisionCardInput, ResolveDecisionCardOutcome, RoutineMutation,
    RuntimeProviderConfigRecord, TeamMutation, TicketMutation, UpdateLinkedHostInput,
    UpdateLinkedHostPresenceInput, extend_turn_limit_if_exhausted, format_chat_message_preview,
    merge_locked_product_policy, resolve_locked_decision_card, resolve_locked_workflow,
    terminal_chat_event,
};
use super::types::{
    AgentQuestionAnswer, AgentQuestionItem, AgentQuestionSourceKind, AgentQuestionStatus,
};

#[derive(Default)]
struct MemoryOwnerState {
    roster: OrgRoster,
    organizations: HashMap<OrgId, Organization>,
    teams: HashMap<(OrgId, TeamId), Team>,
    agents: HashMap<(OrgId, AgentId), Agent>,
    agent_metadata: HashMap<(OrgId, AgentId), AgentMetadata>,
    products: HashMap<(OrgId, ProductId), ProductRecord>,
    product_policies: HashMap<(OrgId, ProductId), ProductPolicy>,
    product_auto_merge: HashMap<(OrgId, ProductId), Vec<String>>,
    projects: HashMap<(OrgId, ProjectId), ProjectRecord>,
    project_scopes: HashMap<(OrgId, ProjectId), ProjectScope>,
    project_guardrails: HashMap<(OrgId, ProjectId), ProjectGuardrails>,
    routines: HashMap<(OrgId, String), RoutineRecord>,
    tickets: HashMap<(OrgId, TicketId), TicketRecord>,
    ticket_rejection_holds: HashSet<(OrgId, TicketId)>,
    executions: HashMap<(OrgId, ExecutionId), ExecutionRunRecord>,
    project_stops: HashMap<(OrgId, ProjectId), StopControl>,
    ticket_stops: HashMap<(OrgId, TicketId), StopControl>,
    decision_cards: HashMap<(OrgId, DecisionCardId), DecisionCardRecord>,
    pending_questions: HashMap<(OrgId, String), PendingQuestionRecord>,
    review_gates: HashMap<(RepoIdentifier, i64), (OrgId, Option<TicketId>, ReviewGate)>,
    saved_views: HashMap<(OrgId, String), SavedViewRecord>,
    artifacts: HashMap<(OrgId, String), ArtifactReference>,
    linear_mappings: HashMap<(OrgId, TeamId), Vec<LinearTeamStatusMapping>>,
    chat_sessions: HashMap<(OrgId, ChatSessionId), AgentChatSessionRecord>,
    chat_messages: HashMap<(OrgId, ChatSessionId), Vec<AgentChatMessageRecord>>,
    chat_turns: HashMap<(OrgId, ChatSessionId), Vec<AgentChatTurnRecord>>,
    chat_events: HashMap<(OrgId, ChatSessionId), Vec<AgentChatEventRecord>>,
    chat_runtime_handles: HashMap<(OrgId, ChatSessionId), AgentChatRuntimeHandleRecord>,
    runtime_provider_configs: HashMap<(OrgId, RuntimeKind), RuntimeProviderConfigRecord>,
    linked_hosts: HashMap<(OrgId, HostId), LinkedHostRecord>,
    host_pairing_tokens: HashMap<String, HostPairingTokenRecord>,
    agent_harness_auth: HashMap<(OrgId, AgentId), AgentHarnessAuthRecord>,
    org_runtime_model_policies: HashMap<(OrgId, RuntimeKind), OrgRuntimeModelPolicyRecord>,
    fail_org_runtime_model_policy_reads: bool,
    fail_chat_runtime_handle_upserts: bool,
    comms_rooms: HashMap<(OrgId, RoomId), CommsRoomRecord>,
    comms_participants: HashMap<(OrgId, RoomId), Vec<CommsParticipantRecord>>,
    comms_messages: HashMap<(OrgId, RoomId), Vec<CommsMessageRecord>>,
    comms_turns: HashMap<(OrgId, RoomId), Vec<CommsTurnRecord>>,
    comms_events: HashMap<(OrgId, RoomId), Vec<CommsEventRecord>>,
    agent_questions: HashMap<(OrgId, String), AgentQuestionItem>,
}

/// Reference in-memory [`OwnerBackend`] used by `AppState::new` and offline test harnesses.
#[derive(Default)]
pub struct InMemoryOwnerBackend {
    inner: RwLock<MemoryOwnerState>,
    #[cfg(test)]
    failure: std::sync::Mutex<Option<(&'static str, usize)>>,
    #[cfg(test)]
    pub(crate) failing_chat_commits: std::sync::Mutex<Option<FailingChatCommits>>,
    /// Takes the turn out of `running` just before the next Stop is recorded.
    #[cfg(test)]
    pub(crate) close_before_interrupt: std::sync::Mutex<Option<ChatTurnStatus>>,
    /// How many Stops find the turn requeued, then claimed again before they can cancel it.
    #[cfg(test)]
    pub(crate) requeue_races: std::sync::atomic::AtomicUsize,
    #[cfg(test)]
    claim_shutdown: std::sync::Mutex<Option<std::sync::Arc<std::sync::atomic::AtomicBool>>>,
}

/// Fails the first `failures` chat completions with `error` and records every attempt.
#[cfg(test)]
pub(crate) struct FailingChatCommits {
    pub(crate) failures: usize,
    pub(crate) error: fn() -> OwnerError,
    pub(crate) attempts: Vec<CompleteChatTurnInput>,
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

    #[cfg(test)]
    pub(crate) fn fail_after(&self, operation: &'static str, successes: usize) {
        *self.failure.lock().unwrap() = Some((operation, successes));
    }

    #[cfg(test)]
    pub(crate) fn clear_failure(&self) {
        *self.failure.lock().unwrap() = None;
    }

    #[cfg(test)]
    fn check_failure(&self, operation: &str) -> Result<(), OwnerError> {
        if let Some((name, remaining)) = self.failure.lock().unwrap().as_mut()
            && *name == operation
        {
            if *remaining == 0 {
                return Err(OwnerError::Internal);
            }
            *remaining -= 1;
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) async fn expire_chat_lease(&self, org: &OrgId, session: &ChatSessionId) {
        let mut guard = self.inner.write().await;
        let turns = guard
            .chat_turns
            .get_mut(&(org.clone(), session.clone()))
            .unwrap();
        let running = turns
            .iter_mut()
            .find(|t| t.status == ChatTurnStatus::Running)
            .unwrap();
        running.leased_until = Some(Utc::now() - ChronoDuration::seconds(1));
    }

    #[cfg(test)]
    pub(crate) fn shutdown_during_claim(
        &self,
        flag: std::sync::Arc<std::sync::atomic::AtomicBool>,
    ) {
        *self.claim_shutdown.lock().unwrap() = Some(flag);
    }

    /// Fault-injection hook for tests verifying fail-closed model policy enforcement.
    pub async fn set_fail_org_runtime_model_policy_reads(&self, fail: bool) {
        let mut guard = self.inner.write().await;
        guard.fail_org_runtime_model_policy_reads = fail;
    }

    /// Fault-injection hook for tests verifying error propagation when handle refresh fails.
    pub async fn set_fail_chat_runtime_handle_upserts(&self, fail: bool) {
        let mut guard = self.inner.write().await;
        guard.fail_chat_runtime_handle_upserts = fail;
    }

    pub async fn seed_organization(&self, org: Organization) -> Result<(), RosterError> {
        let mut guard = self.inner.write().await;
        guard.roster.register_organization(org.clone())?;
        guard.organizations.insert(org.id().clone(), org);
        Ok(())
    }

    pub async fn seed_linked_host(&self, host: LinkedHostRecord) {
        let mut guard = self.inner.write().await;
        guard
            .linked_hosts
            .insert((host.org_id.clone(), host.id.clone()), host);
    }

    pub async fn seed_team(&self, team: Team) -> Result<(), RosterError> {
        let mut guard = self.inner.write().await;
        guard.roster.register_team(team.clone())?;
        guard
            .teams
            .insert((team.org_id().clone(), team.id().clone()), team);
        Ok(())
    }

    pub async fn seed_agent(&self, agent: Agent) -> Result<(), RosterError> {
        let mut guard = self.inner.write().await;
        guard.roster.register_agent(agent.clone())?;
        let key = (agent.org_id().clone(), agent.id().clone());
        guard.agents.insert(key.clone(), agent);
        guard
            .agent_metadata
            .entry(key)
            .or_insert_with(|| AgentMetadata {
                model: None,
                profile: None,
                updated_at: Some(Utc::now()),
            });
        Ok(())
    }

    pub async fn seed_product(&self, product: Product) {
        let now = Utc::now();
        self.inner.write().await.products.insert(
            (product.org_id().clone(), product.id().clone()),
            ProductRecord {
                product,
                created_at: now,
                updated_at: now,
            },
        );
    }

    pub async fn seed_product_policy(&self, policy: ProductPolicy) {
        let mut guard = self.inner.write().await;
        let key = (policy.org_id.clone(), policy.product_id.clone());
        if !guard.products.contains_key(&key) {
            let name = default_product_name_from_id(&policy.product_id);
            let base_slug = slugify_product_name(&name);
            let mut slug = base_slug.clone();
            let mut suffix = 2usize;
            while guard.products.values().any(|existing| {
                existing.product.org_id() == &policy.org_id && existing.product.slug() == slug
            }) {
                slug = format!("{base_slug}-{suffix}");
                suffix += 1;
            }
            let now = Utc::now();
            if let Ok(product) = Product::new(
                policy.product_id.clone(),
                policy.org_id.clone(),
                name,
                slug,
                "",
                ProductStatus::Active,
            ) {
                guard.products.insert(
                    key.clone(),
                    ProductRecord {
                        product,
                        created_at: now,
                        updated_at: now,
                    },
                );
            }
        }
        guard.product_policies.insert(key, policy);
    }

    pub async fn seed_project(&self, project: ProjectRecord) {
        self.inner
            .write()
            .await
            .projects
            .insert((project.org_id.clone(), project.id.clone()), project);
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

    pub async fn seed_project_stop(
        &self,
        org_id: OrgId,
        project_id: ProjectId,
        control: StopControl,
    ) {
        self.inner
            .write()
            .await
            .project_stops
            .insert((org_id, project_id), control);
    }

    pub async fn seed_ticket_stop(&self, org_id: OrgId, ticket_id: TicketId, control: StopControl) {
        self.inner
            .write()
            .await
            .ticket_stops
            .insert((org_id, ticket_id), control);
    }

    pub async fn seed_decision_card(&self, card: DecisionCard) {
        self.seed_decision_card_with_metadata(card, json!({})).await;
    }

    pub async fn seed_decision_card_with_metadata(
        &self,
        card: DecisionCard,
        inbox_metadata: Value,
    ) {
        let now = Utc::now();
        let resolved_at = card.resolution().map(|_| now);
        self.inner.write().await.decision_cards.insert(
            (card.org_id().clone(), card.id().clone()),
            DecisionCardRecord {
                card,
                inbox_metadata,
                created_at: now,
                resolved_at,
            },
        );
    }

    pub async fn seed_project_scope(&self, scope: ProjectScope) {
        self.inner
            .write()
            .await
            .project_scopes
            .insert((scope.org_id().clone(), scope.project_id().clone()), scope);
    }

    pub async fn seed_routine(&self, routine: RoutineRecord) {
        self.inner
            .write()
            .await
            .routines
            .insert((routine.org_id.clone(), routine.id.clone()), routine);
    }

    pub async fn seed_artifact(&self, artifact: ArtifactReference) {
        self.inner
            .write()
            .await
            .artifacts
            .insert((artifact.org_id.clone(), artifact.id.clone()), artifact);
    }

    pub async fn seed_linear_mappings(
        &self,
        org_id: OrgId,
        team_id: TeamId,
        mappings: Vec<LinearTeamStatusMapping>,
    ) {
        self.inner
            .write()
            .await
            .linear_mappings
            .insert((org_id, team_id), mappings);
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

// The caller holds the write lock and has validated the session and turn.
fn insert_chat_event(
    guard: &mut MemoryOwnerState,
    input: &AppendChatEventInput,
) -> AgentChatEventRecord {
    let key = (input.org_id.clone(), input.session_id.clone());
    let now = Utc::now();
    let events = guard.chat_events.entry(key.clone()).or_default();
    let seq = events.last().map(|e| e.seq + 1).unwrap_or(1);
    let record = AgentChatEventRecord {
        org_id: input.org_id.clone(),
        session_id: input.session_id.clone(),
        seq,
        turn_id: input.turn_id.clone(),
        event_type: input.event_type.trim().to_string(),
        payload_json: input.payload_json.clone(),
        created_at: now,
    };
    events.push(record.clone());

    if let Some(session) = guard.chat_sessions.get_mut(&key) {
        session.latest_event_seq = session.latest_event_seq.max(seq);
        if input.mark_needs_attention {
            session.needs_attention = true;
        }
        session.updated_at = now;
    }
    record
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
        #[cfg(test)]
        self.check_failure("get_organization")?;
        let guard = self.inner.read().await;
        Ok(guard.roster.organization(org_id).cloned())
    }

    async fn list_agents_for_org(&self, org_id: &OrgId) -> Result<Vec<Agent>, OwnerError> {
        #[cfg(test)]
        self.check_failure("list_agents_for_org")?;
        let guard = self.inner.read().await;
        let mut agents: Vec<Agent> = guard
            .agents
            .values()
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
        #[cfg(test)]
        self.check_failure("get_agent")?;
        let guard = self.inner.read().await;
        Ok(guard
            .agents
            .get(&(org_id.clone(), agent_id.clone()))
            .cloned())
    }

    async fn list_products_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ProductRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut products: Vec<ProductRecord> = guard
            .products
            .values()
            .filter(|p| p.product.org_id() == org_id)
            .cloned()
            .collect();
        products.sort_by(|a, b| {
            (a.created_at, a.product.id().as_str()).cmp(&(b.created_at, b.product.id().as_str()))
        });
        Ok(products)
    }

    async fn get_product(
        &self,
        org_id: &OrgId,
        product_id: &ProductId,
    ) -> Result<Option<ProductRecord>, OwnerError> {
        let guard = self.inner.read().await;
        Ok(guard
            .products
            .get(&(org_id.clone(), product_id.clone()))
            .cloned())
    }

    async fn create_product_with_policy(
        &self,
        product: &Product,
        policy: &ProductPolicy,
        auto_merge_repos: &[String],
    ) -> Result<ProductRecord, OwnerError> {
        let mut guard = self.inner.write().await;
        if !guard.organizations.contains_key(product.org_id()) {
            return Err(OwnerError::NotFound("organization not found"));
        }
        if guard.products.keys().any(|(_, id)| id == product.id()) {
            return Err(OwnerError::Conflict("product identifier already exists"));
        }
        let target_slug = product.slug().to_ascii_lowercase();
        if guard.products.values().any(|existing| {
            existing.product.org_id() == product.org_id()
                && existing.product.slug().eq_ignore_ascii_case(&target_slug)
        }) {
            return Err(OwnerError::Conflict(
                "a product with this slug already exists in the organization",
            ));
        }

        let now = Utc::now();
        let record = ProductRecord {
            product: product.clone(),
            created_at: now,
            updated_at: now,
        };
        let key = (product.org_id().clone(), product.id().clone());
        guard.products.insert(key.clone(), record.clone());
        guard.product_policies.insert(key.clone(), policy.clone());
        guard
            .product_auto_merge
            .insert(key, auto_merge_repos.to_vec());
        Ok(record)
    }

    async fn mutate_product(
        &self,
        org_id: &OrgId,
        product_id: &ProductId,
        mutation: &ProductMutation,
    ) -> Result<Option<ProductRecord>, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (org_id.clone(), product_id.clone());
        let Some(existing) = guard.products.get(&key).cloned() else {
            return Ok(None);
        };

        if mutation.status == Some(ProductStatus::Archived) {
            let product_project_ids: HashSet<&ProjectId> = guard
                .projects
                .values()
                .filter(|p| &p.org_id == org_id && &p.product_id == product_id)
                .map(|p| &p.id)
                .collect();
            let has_active_execution = guard.executions.values().any(|run| {
                run.record.org_id() == org_id
                    && product_project_ids.contains(run.record.project_id())
                    && run.record.outcome().holds_ownership_lock()
            });
            if has_active_execution {
                return Err(OwnerError::Conflict(
                    "cannot archive product while projects or tickets have active or held executions",
                ));
            }
        }

        let mut next_product = existing.product;
        if let Some(ref name) = mutation.name {
            next_product
                .set_name(name.clone())
                .map_err(|_| OwnerError::BadRequest("invalid product name"))?;
        }
        if let Some(ref description) = mutation.description {
            next_product
                .set_description(description.clone())
                .map_err(|_| OwnerError::BadRequest("invalid product description"))?;
        }
        if let Some(status) = mutation.status {
            next_product.set_status(status);
        }

        let updated = ProductRecord {
            product: next_product,
            created_at: existing.created_at,
            updated_at: Utc::now(),
        };
        guard.products.insert(key, updated.clone());
        Ok(Some(updated))
    }

    async fn list_product_policies_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ProductPolicy>, OwnerError> {
        let guard = self.inner.read().await;
        let mut policies: Vec<ProductPolicy> = guard
            .product_policies
            .values()
            .filter(|p| &p.org_id == org_id)
            .cloned()
            .collect();
        policies.sort_by(|a, b| a.product_id.cmp(&b.product_id));
        Ok(policies)
    }

    async fn list_projects_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ProjectRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut projects: Vec<ProjectRecord> = guard
            .projects
            .values()
            .filter(|g| &g.org_id == org_id)
            .cloned()
            .collect();
        projects.sort_by(|a, b| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
        Ok(projects)
    }

    async fn get_project(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectRecord>, OwnerError> {
        #[cfg(test)]
        self.check_failure("get_project")?;
        let guard = self.inner.read().await;
        Ok(guard
            .projects
            .get(&(org_id.clone(), project_id.clone()))
            .cloned())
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
        #[cfg(test)]
        self.check_failure("get_ticket")?;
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
        let Some(product) = guard
            .products
            .get(&(ticket.org_id.clone(), ticket.product_id.clone()))
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };
        if product.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot create tickets under an archived product",
            ));
        }
        let Some(project) = guard
            .projects
            .get(&(ticket.org_id.clone(), ticket.project_id.clone()))
        else {
            return Err(OwnerError::NotFound("project not found in organization"));
        };
        if project.product_id != ticket.product_id {
            return Err(OwnerError::BadRequest(
                "project does not belong to the specified product",
            ));
        }
        if matches!(
            project.status,
            crate::db::ProjectStatus::Completed | crate::db::ProjectStatus::Cancelled
        ) {
            return Err(OwnerError::Conflict(
                "cannot create tickets under a completed or cancelled project",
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

        let Some((existing_product_id, existing_workflow)) = guard
            .tickets
            .get(&(org_id.clone(), ticket_id.clone()))
            .map(|t| (t.product_id.clone(), t.workflow.clone()))
        else {
            return Ok(false);
        };
        if guard
            .products
            .get(&(org_id.clone(), existing_product_id))
            .is_some_and(|p| p.product.status().is_archived())
        {
            return Err(OwnerError::Conflict(
                "cannot modify tickets under an archived product",
            ));
        }

        if let Some(Some(ref agent_id)) = mutation.assign_agent
            && !guard
                .agents
                .contains_key(&(org_id.clone(), agent_id.clone()))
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
        let prev_stage = ticket.workflow.stage();
        let next_stage = next_workflow.stage();
        ticket.workflow = next_workflow;
        ticket.updated_at = Utc::now();
        if prev_stage != TicketStage::Blocked || next_stage != TicketStage::Blocked {
            guard
                .ticket_rejection_holds
                .remove(&(org_id.clone(), ticket_id.clone()));
        }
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
        for ((g_org, project_id), ctrl) in &guard.project_stops {
            if g_org == org_id {
                controls.projects.push((project_id.clone(), ctrl.clone()));
            }
        }
        for ((t_org, ticket_id), ctrl) in &guard.ticket_stops {
            if t_org == org_id {
                controls.tickets.push((ticket_id.clone(), ctrl.clone()));
            }
        }
        controls.projects.sort_by(|a, b| a.0.cmp(&b.0));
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
        let project_id = root_ticket.project_id.clone();

        // Collect durable descendant ticket subtree.
        let mut subtree: HashSet<TicketId> = HashSet::new();
        subtree.insert(ticket_id.clone());
        loop {
            let mut added = false;
            for ticket in guard.tickets.values() {
                if &ticket.org_id == org_id
                    && ticket.project_id == project_id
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
                && run.record.project_id() == &project_id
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
                    Some(StopScope::Project) => Some(StopScope::Project),
                    _ => Some(StopScope::Ticket),
                };
                run.record = ExecutionRecord::from_persisted(
                    run.record.execution_id().clone(),
                    run.record.org_id().clone(),
                    run.record.project_id().clone(),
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

    async fn clear_ticket_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<bool, OwnerError> {
        let mut guard = self.inner.write().await;
        let Some(ticket_product_id) = guard
            .tickets
            .get(&(org_id.clone(), ticket_id.clone()))
            .map(|t| t.product_id.clone())
        else {
            return Err(OwnerError::NotFound("ticket not found"));
        };
        if guard
            .products
            .get(&(org_id.clone(), ticket_product_id))
            .is_some_and(|p| p.product.status().is_archived())
        {
            return Err(OwnerError::Conflict(
                "cannot resume tickets under an archived product",
            ));
        }
        Ok(guard
            .ticket_stops
            .remove(&(org_id.clone(), ticket_id.clone()))
            .is_some())
    }

    async fn list_pending_decision_cards(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<DecisionCard>, OwnerError> {
        let guard = self.inner.read().await;
        let mut cards: Vec<DecisionCard> = guard
            .decision_cards
            .values()
            .filter(|rec| rec.card.org_id() == org_id && rec.card.resolution().is_none())
            .map(|rec| rec.card.clone())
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

    async fn get_product_policy(
        &self,
        org_id: &OrgId,
        product_id: &ProductId,
    ) -> Result<Option<ProductPolicy>, OwnerError> {
        let guard = self.inner.read().await;
        Ok(guard
            .product_policies
            .get(&(org_id.clone(), product_id.clone()))
            .cloned())
    }

    async fn list_teams_for_org(&self, org_id: &OrgId) -> Result<Vec<Team>, OwnerError> {
        #[cfg(test)]
        self.check_failure("list_teams_for_org")?;
        let guard = self.inner.read().await;
        let mut teams: Vec<Team> = guard
            .teams
            .values()
            .filter(|t| t.org_id() == org_id)
            .cloned()
            .collect();
        teams.sort_by(|a, b| a.id().cmp(b.id()));
        Ok(teams)
    }

    async fn mutate_team(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        mutation: &TeamMutation,
    ) -> Result<Option<Team>, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (org_id.clone(), team_id.clone());
        let Some(existing) = guard.teams.get(&key).cloned() else {
            return Ok(None);
        };

        let mut roster = build_memory_org_roster(&guard, org_id)?;
        let next_lead = match &mutation.lead_agent_id {
            Some(opt) => {
                roster
                    .set_team_lead(team_id, opt.clone())
                    .map_err(map_roster_err_to_owner)?;
                opt.clone()
            }
            None => existing.lead_agent_id().cloned(),
        };

        let next_name = mutation.name.as_deref().unwrap_or_else(|| existing.name());
        let mut rebuilt = Team::new(
            existing.id().clone(),
            existing.org_id().clone(),
            next_name,
            existing.key(),
        )
        .map_err(|_| OwnerError::BadRequest("invalid team attributes"))?;
        if let Some(lead) = next_lead {
            rebuilt = rebuilt.with_lead(lead);
        }
        guard.teams.insert(key, rebuilt.clone());
        Ok(Some(rebuilt))
    }

    async fn list_agent_metadata_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<HashMap<AgentId, AgentMetadata>, OwnerError> {
        #[cfg(test)]
        self.check_failure("list_agent_metadata_for_org")?;
        let guard = self.inner.read().await;
        let mut out = HashMap::new();
        for ((a_org, agent_id), meta) in &guard.agent_metadata {
            if a_org == org_id {
                out.insert(agent_id.clone(), meta.clone());
            }
        }
        Ok(out)
    }

    async fn create_agent(
        &self,
        agent: &Agent,
        model: Option<&str>,
        profile: Option<&str>,
    ) -> Result<(), OwnerError> {
        let mut guard = self.inner.write().await;
        if !guard.organizations.contains_key(agent.org_id()) {
            return Err(OwnerError::NotFound("organization not found"));
        }
        super::validate_runtime_chat_autonomy(agent.runtime(), agent.chat_autonomy_mode())?;
        if let Some(m) = model.map(str::trim).filter(|s| !s.is_empty())
            && let Some(policy) = guard
                .org_runtime_model_policies
                .get(&(agent.org_id().clone(), agent.runtime()))
            && !crate::hosts::model_allowed_by_policy(m, &policy.allowed_models)
        {
            return Err(OwnerError::BadRequest(
                "selected model is not permitted by organization model policy",
            ));
        }
        if !guard
            .teams
            .contains_key(&(agent.org_id().clone(), agent.team_id().clone()))
        {
            return Err(OwnerError::NotFound("team not found in organization"));
        }
        if let Some(manager_id) = agent.reports_to()
            && !guard
                .agents
                .contains_key(&(agent.org_id().clone(), manager_id.clone()))
        {
            return Err(OwnerError::NotFound(
                "reporting manager agent not found in organization",
            ));
        }
        if let Some(host_id) = agent.host_id()
            && !host_id.is_local()
        {
            let host_valid = guard
                .linked_hosts
                .get(&(agent.org_id().clone(), host_id.clone()))
                .is_some_and(|h| h.status == "active");
            if !host_valid {
                return Err(OwnerError::BadRequest(
                    "assigned host_id must be host_local or an active linked host in this organization",
                ));
            }
        }
        let key = (agent.org_id().clone(), agent.id().clone());
        if guard.agents.keys().any(|(_, id)| id == agent.id()) {
            return Err(OwnerError::Conflict("agent identifier already exists"));
        }
        guard
            .roster
            .register_agent(agent.clone())
            .map_err(|_| OwnerError::Conflict("agent registration violates roster invariants"))?;
        guard.agents.insert(key.clone(), agent.clone());
        guard.agent_metadata.insert(
            key,
            AgentMetadata {
                model: model
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string),
                profile: profile
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string),
                updated_at: Some(Utc::now()),
            },
        );
        Ok(())
    }

    async fn mutate_agent_config(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        mutation: &AgentConfigMutation,
    ) -> Result<bool, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (org_id.clone(), agent_id.clone());
        let Some(existing) = guard.agents.get(&key).cloned() else {
            return Ok(false);
        };

        let next_team = mutation
            .team_id
            .clone()
            .unwrap_or_else(|| existing.team_id().clone());
        if let Some(ref requested_team) = mutation.team_id
            && !guard
                .teams
                .contains_key(&(org_id.clone(), requested_team.clone()))
        {
            return Err(OwnerError::NotFound("team not found in organization"));
        }
        let next_runtime = mutation.runtime_kind.unwrap_or_else(|| existing.runtime());
        let next_host = match &mutation.host_id {
            Some(opt) => opt.clone(),
            None => existing.host_id().cloned(),
        };
        let prev_effective_host = existing
            .host_id()
            .map(HostId::as_str)
            .unwrap_or(dispatch_core::LOCAL_HOST_ID);
        let next_effective_host = next_host
            .as_ref()
            .map(HostId::as_str)
            .unwrap_or(dispatch_core::LOCAL_HOST_ID);
        let team_changes = &next_team != existing.team_id();
        let host_changes = next_effective_host != prev_effective_host;
        let runtime_changes = next_runtime != existing.runtime();
        let next_status = mutation.status.unwrap_or_else(|| existing.status());
        if team_changes || host_changes || runtime_changes {
            let has_active = guard.executions.values().any(|run| {
                run.record.org_id() == org_id
                    && run.record.agent_id() == agent_id
                    && run.record.outcome().holds_ownership_lock()
            });
            if has_active {
                return Err(OwnerError::Conflict(
                    "cannot change team, runtime, or host binding while agent holds an active execution",
                ));
            }
        }
        let reenabling_from_disabled = existing.status() == AgentStatus::Disabled
            && matches!(next_status, AgentStatus::Active | AgentStatus::Paused);
        if (host_changes || reenabling_from_disabled)
            && let Some(ref requested_host) = next_host
            && !requested_host.is_local()
        {
            let host_valid = guard
                .linked_hosts
                .get(&(org_id.clone(), requested_host.clone()))
                .is_some_and(|h| h.status == "active");
            if !host_valid {
                return Err(OwnerError::BadRequest(
                    "assigned host_id must be host_local or an active linked host in this organization",
                ));
            }
        }

        let next_name = mutation.name.as_deref().unwrap_or_else(|| existing.name());
        let next_role = mutation.role.as_deref().unwrap_or_else(|| existing.role());
        let next_autonomy = mutation
            .chat_autonomy_mode
            .unwrap_or_else(|| existing.chat_autonomy_mode());
        super::validate_runtime_chat_autonomy(next_runtime, next_autonomy)?;
        let next_model_candidate: Option<String> = match &mutation.model {
            Some(opt) => opt.clone(),
            None if runtime_changes => None,
            None => guard.agent_metadata.get(&key).and_then(|m| m.model.clone()),
        };
        if (mutation.model.is_some() || runtime_changes)
            && let Some(policy) = guard
                .org_runtime_model_policies
                .get(&(org_id.clone(), next_runtime))
            && !policy.allowed_models.is_empty()
        {
            match next_model_candidate
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                None if !runtime_changes => {
                    return Err(OwnerError::BadRequest(
                        "organization model policy requires selecting an allowlisted model",
                    ));
                }
                None => {}
                Some(m) if !crate::hosts::model_allowed_by_policy(m, &policy.allowed_models) => {
                    return Err(OwnerError::BadRequest(
                        "selected model is not permitted by organization model policy",
                    ));
                }
                Some(_) => {}
            }
        }

        let next_reports_to = match &mutation.reports_to {
            Some(opt) => {
                let mut roster = build_memory_org_roster(&guard, org_id)?;
                roster
                    .set_manager(agent_id, opt.clone())
                    .map_err(map_roster_err_to_owner)?;
                opt.clone()
            }
            None => existing.reports_to().cloned(),
        };

        let mut rebuilt = match next_host {
            Some(host) => Agent::new_with_host(
                existing.id().clone(),
                existing.org_id().clone(),
                next_team.clone(),
                next_name,
                next_role,
                next_runtime,
                host,
            ),
            None => Agent::new(
                existing.id().clone(),
                existing.org_id().clone(),
                next_team.clone(),
                next_name,
                next_role,
                next_runtime,
            ),
        }
        .map_err(|_| OwnerError::Internal)?
        .with_credentials(existing.credential_grants().iter().cloned())
        .with_permissions(existing.execution_permissions().iter().copied())
        .with_status(next_status)
        .with_chat_autonomy_mode(next_autonomy);

        if let Some(manager_id) = next_reports_to {
            rebuilt = rebuilt
                .with_manager(manager_id)
                .map_err(|_| OwnerError::BadRequest("invalid reports_to manager"))?;
        }

        if team_changes {
            let old_team_key = (org_id.clone(), existing.team_id().clone());
            if let Some(old_team) = guard.teams.get(&old_team_key).cloned()
                && old_team.lead_agent_id() == Some(agent_id)
            {
                let cleared = Team::new(
                    old_team.id().clone(),
                    old_team.org_id().clone(),
                    old_team.name(),
                    old_team.key(),
                )
                .map_err(|_| OwnerError::Internal)?;
                guard.teams.insert(old_team_key, cleared);
            }

            // Remove the reassigned agent from any `intra_team` comms rooms of their previous
            // team, cancel their queued turns there, and pause any room left with 0 participants.
            let now = Utc::now();
            let affected_room_keys: Vec<(OrgId, RoomId)> = guard
                .comms_rooms
                .iter()
                .filter(|((r_org, _), room)| {
                    r_org == org_id && room.kind == CommsRoomKind::IntraTeam
                })
                .filter_map(|(r_key, _)| {
                    let is_member = guard
                        .comms_participants
                        .get(r_key)
                        .is_some_and(|list| list.iter().any(|p| &p.agent_id == agent_id));
                    is_member.then(|| r_key.clone())
                })
                .collect();

            for r_key in affected_room_keys {
                let remaining_count = if let Some(list) = guard.comms_participants.get_mut(&r_key) {
                    list.retain(|p| &p.agent_id != agent_id);
                    list.len()
                } else {
                    0
                };
                if let Some(turns) = guard.comms_turns.get_mut(&r_key) {
                    for t in turns.iter_mut() {
                        if t.status == CommsTurnStatus::Queued
                            && (&t.target_agent_id == agent_id || remaining_count == 0)
                        {
                            t.status = CommsTurnStatus::Cancelled;
                            t.error_message =
                                Some("Target agent moved to a different team".to_string());
                            t.completed_at = Some(now);
                        }
                    }
                }
                if let Some(room) = guard.comms_rooms.get_mut(&r_key) {
                    room.updated_at = advance_timestamp(room.updated_at, now);
                    if remaining_count == 0 && !room.status.is_closed() {
                        room.status = CommsRoomStatus::Paused;
                        room.pause_reason = Some(
                            "Paused after last team participant moved to a different team"
                                .to_string(),
                        );
                    }
                }
            }
        }

        guard.agents.insert(key.clone(), rebuilt);
        if runtime_changes || host_changes {
            guard.agent_harness_auth.remove(&key);
        }
        if runtime_changes && !next_runtime.supports_auto_approve() {
            let now = Utc::now();
            for session in guard.chat_sessions.values_mut() {
                if session.org_id == *org_id
                    && session.agent_id == *agent_id
                    && session.autonomy_override
                        == Some(dispatch_core::ChatAutonomyMode::AutoApprove)
                {
                    session.autonomy_override = Some(dispatch_core::ChatAutonomyMode::AutoEdit);
                    session.updated_at = now;
                }
            }
        }
        let meta = guard.agent_metadata.entry(key).or_default();
        if let Some(ref model_opt) = mutation.model {
            meta.model = model_opt.clone();
        } else if runtime_changes {
            meta.model = None;
        }
        if let Some(ref profile_opt) = mutation.profile {
            meta.profile = profile_opt.clone();
        }
        meta.updated_at = Some(Utc::now());
        Ok(true)
    }

    async fn list_decision_cards_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<DecisionCardRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut cards: Vec<DecisionCardRecord> = guard
            .decision_cards
            .values()
            .filter(|rec| rec.card.org_id() == org_id)
            .cloned()
            .collect();
        cards.sort_by(|a, b| {
            (a.created_at, a.card.id().as_str()).cmp(&(b.created_at, b.card.id().as_str()))
        });
        Ok(cards)
    }

    async fn list_pending_comms_approval_cards_for_turn(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: &RoomTurnId,
    ) -> Result<Vec<DecisionCardRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut cards: Vec<DecisionCardRecord> = guard
            .decision_cards
            .values()
            .filter(|rec| {
                rec.card.org_id() == org_id
                    && rec.card.is_pending()
                    && rec
                        .inbox_metadata
                        .get("comms_approval")
                        .and_then(Value::as_bool)
                        == Some(true)
                    && rec
                        .inbox_metadata
                        .get("comms_room_id")
                        .and_then(Value::as_str)
                        == Some(room_id.as_str())
                    && rec
                        .inbox_metadata
                        .get("comms_turn_id")
                        .and_then(Value::as_str)
                        == Some(turn_id.as_str())
            })
            .cloned()
            .collect();
        cards.sort_by(|a, b| {
            (a.created_at, a.card.id().as_str()).cmp(&(b.created_at, b.card.id().as_str()))
        });
        Ok(cards)
    }

    async fn get_decision_card_record(
        &self,
        org_id: &OrgId,
        card_id: &DecisionCardId,
    ) -> Result<Option<DecisionCardRecord>, OwnerError> {
        let guard = self.inner.read().await;
        Ok(guard
            .decision_cards
            .get(&(org_id.clone(), card_id.clone()))
            .cloned())
    }

    async fn create_decision_card_with_metadata(
        &self,
        card: &DecisionCard,
        inbox_metadata: &Value,
    ) -> Result<(), OwnerError> {
        let mut guard = self.inner.write().await;
        let Some(product_record) = guard
            .products
            .get(&(card.org_id().clone(), card.product_id().clone()))
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };
        if product_record.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot create decision cards under an archived product",
            ));
        }
        let key = (card.org_id().clone(), card.id().clone());
        if guard.decision_cards.contains_key(&key) {
            return Err(OwnerError::Conflict(
                "decision card identifier already exists",
            ));
        }
        let now = Utc::now();
        guard.decision_cards.insert(
            key,
            DecisionCardRecord {
                card: card.clone(),
                inbox_metadata: inbox_metadata.clone(),
                created_at: now,
                resolved_at: card.resolution().map(|_| now),
            },
        );
        Ok(())
    }

    async fn resolve_decision_card_atomic(
        &self,
        org_id: &OrgId,
        card_id: &DecisionCardId,
        input: &ResolveDecisionCardInput,
    ) -> Result<ResolveDecisionCardOutcome, OwnerError> {
        let mut guard = self.inner.write().await;
        resolve_decision_card_in_state(&mut guard, org_id, card_id, input)
    }

    async fn list_artifacts_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ArtifactReference>, OwnerError> {
        let guard = self.inner.read().await;
        let mut out: Vec<ArtifactReference> = guard
            .artifacts
            .values()
            .filter(|a| &a.org_id == org_id)
            .cloned()
            .collect();
        out.sort_by(|a, b| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
        Ok(out)
    }

    async fn list_project_scopes_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<HashMap<ProjectId, ProjectScope>, OwnerError> {
        let guard = self.inner.read().await;
        let mut out = HashMap::new();
        for ((g_org, project_id), scope) in &guard.project_scopes {
            if g_org == org_id {
                out.insert(project_id.clone(), scope.clone());
            }
        }
        Ok(out)
    }

    async fn list_project_guardrails_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<HashMap<ProjectId, ProjectGuardrails>, OwnerError> {
        let guard = self.inner.read().await;
        let mut out = HashMap::new();
        for ((g_org, project_id), g) in &guard.project_guardrails {
            if g_org == org_id {
                out.insert(project_id.clone(), *g);
            }
        }
        Ok(out)
    }

    async fn create_project_with_scope(
        &self,
        project: &ProjectRecord,
        scope: Option<&ProjectScope>,
        guardrails: Option<ProjectGuardrails>,
    ) -> Result<(), OwnerError> {
        let mut guard = self.inner.write().await;
        let product = guard
            .products
            .get(&(project.org_id.clone(), project.product_id.clone()))
            .ok_or(OwnerError::NotFound("product not found in organization"))?;
        if product.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot create projects under an archived product",
            ));
        }
        let policy = guard
            .product_policies
            .get(&(project.org_id.clone(), project.product_id.clone()))
            .cloned()
            .ok_or(OwnerError::NotFound("product not found in organization"))?;

        if let Some(project_scope) = scope {
            project_scope
                .validate_against_product(&policy)
                .map_err(|_| OwnerError::BadRequest("project scope cannot widen product policy"))?;
        }
        if let Some(g) = guardrails
            && (g.max_active_secs() > policy.project_guardrails.max_active_secs()
                || g.max_attempts() > policy.project_guardrails.max_attempts()
                || g.max_review_rounds() > policy.project_guardrails.max_review_rounds())
        {
            return Err(OwnerError::BadRequest(
                "project guardrails cannot exceed the parent product's guardrail ceilings",
            ));
        }

        let key = (project.org_id.clone(), project.id.clone());
        if guard.projects.contains_key(&key) {
            return Err(OwnerError::Conflict("project identifier already exists"));
        }
        guard.projects.insert(key.clone(), project.clone());
        if let Some(project_scope) = scope {
            guard
                .project_scopes
                .insert(key.clone(), project_scope.clone());
        }
        if let Some(g) = guardrails {
            guard.project_guardrails.insert(key, g);
        }
        Ok(())
    }

    async fn set_project_stop(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
        control: &StopControl,
    ) -> Result<u64, OwnerError> {
        if control.scope() != StopScope::Project {
            return Err(OwnerError::BadRequest("expected project stop scope"));
        }
        let mut guard = self.inner.write().await;
        if !guard
            .projects
            .contains_key(&(org_id.clone(), project_id.clone()))
        {
            return Err(OwnerError::NotFound("project not found"));
        }
        guard
            .project_stops
            .insert((org_id.clone(), project_id.clone()), control.clone());

        let now = Utc::now();
        let mut affected = 0u64;
        for run in guard.executions.values_mut() {
            if run.record.org_id() == org_id
                && run.record.project_id() == project_id
                && run.record.outcome().holds_ownership_lock()
            {
                let next_outcome = if run.record.outcome() == ExecutionOutcome::Running {
                    ExecutionOutcome::Cancelling
                } else {
                    run.record.outcome()
                };
                run.record = ExecutionRecord::from_persisted(
                    run.record.execution_id().clone(),
                    run.record.org_id().clone(),
                    run.record.project_id().clone(),
                    run.record.ticket_id().clone(),
                    run.record.ancestor_ticket_ids().to_vec(),
                    run.record.agent_id().clone(),
                    run.record.host_id().cloned(),
                    next_outcome,
                    Some(StopScope::Project),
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

    async fn clear_project_stop(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<bool, OwnerError> {
        let mut guard = self.inner.write().await;
        let Some(project_product_id) = guard
            .projects
            .get(&(org_id.clone(), project_id.clone()))
            .map(|p| p.product_id.clone())
        else {
            return Err(OwnerError::NotFound("project not found"));
        };
        if guard
            .products
            .get(&(org_id.clone(), project_product_id))
            .is_some_and(|p| p.product.status().is_archived())
        {
            return Err(OwnerError::Conflict(
                "cannot resume projects under an archived product",
            ));
        }
        Ok(guard
            .project_stops
            .remove(&(org_id.clone(), project_id.clone()))
            .is_some())
    }

    async fn list_routines_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<RoutineRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut out: Vec<RoutineRecord> = guard
            .routines
            .values()
            .filter(|r| &r.org_id == org_id)
            .cloned()
            .collect();
        out.sort_by(|a, b| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
        Ok(out)
    }

    async fn get_routine(
        &self,
        org_id: &OrgId,
        routine_id: &str,
    ) -> Result<Option<RoutineRecord>, OwnerError> {
        let guard = self.inner.read().await;
        Ok(guard
            .routines
            .get(&(org_id.clone(), routine_id.to_string()))
            .cloned())
    }

    async fn create_routine(&self, routine: &RoutineRecord) -> Result<(), OwnerError> {
        let mut guard = self.inner.write().await;
        let Some(product) = guard
            .products
            .get(&(routine.org_id.clone(), routine.product_id.clone()))
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };
        if product.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot create routines under an archived product",
            ));
        }
        if !guard
            .product_policies
            .contains_key(&(routine.org_id.clone(), routine.product_id.clone()))
        {
            return Err(OwnerError::NotFound("product not found in organization"));
        }
        if let Some(ref project_id) = routine.project_id {
            let project = guard
                .projects
                .get(&(routine.org_id.clone(), project_id.clone()))
                .ok_or(OwnerError::NotFound("project not found in organization"))?;
            if project.product_id != routine.product_id {
                return Err(OwnerError::BadRequest(
                    "project does not belong to the specified product",
                ));
            }
            if matches!(
                project.status,
                ProjectStatus::Completed | ProjectStatus::Cancelled
            ) {
                return Err(OwnerError::Conflict(
                    "cannot attach routine to a completed or cancelled project",
                ));
            }
        }
        if let Some(ref agent_id) = routine.assigned_agent_id
            && !guard
                .agents
                .contains_key(&(routine.org_id.clone(), agent_id.clone()))
        {
            return Err(OwnerError::BadRequest(
                "assigned agent does not exist in organization",
            ));
        }
        let key = (routine.org_id.clone(), routine.id.clone());
        if guard.routines.contains_key(&key) {
            return Err(OwnerError::Conflict("routine identifier already exists"));
        }
        guard.routines.insert(key, routine.clone());
        Ok(())
    }

    async fn mutate_routine(
        &self,
        org_id: &OrgId,
        routine_id: &str,
        mutation: &RoutineMutation,
    ) -> Result<bool, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (org_id.clone(), routine_id.to_string());
        let Some(existing_product_id) = guard.routines.get(&key).map(|r| r.product_id.clone())
        else {
            return Ok(false);
        };
        if guard
            .products
            .get(&(org_id.clone(), existing_product_id.clone()))
            .is_some_and(|p| p.product.status().is_archived())
            && !mutation.is_defensive_pause_only()
        {
            return Err(OwnerError::Conflict(
                "cannot modify routines under an archived product",
            ));
        }

        if let Some(Some(ref project_id)) = mutation.project_id {
            let project = guard
                .projects
                .get(&(org_id.clone(), project_id.clone()))
                .ok_or(OwnerError::NotFound("project not found in organization"))?;
            if project.product_id != existing_product_id {
                return Err(OwnerError::BadRequest(
                    "project does not belong to the routine's product",
                ));
            }
            if matches!(
                project.status,
                ProjectStatus::Completed | ProjectStatus::Cancelled
            ) {
                return Err(OwnerError::Conflict(
                    "cannot attach routine to a completed or cancelled project",
                ));
            }
        }
        if let Some(Some(ref agent_id)) = mutation.assigned_agent_id
            && !guard
                .agents
                .contains_key(&(org_id.clone(), agent_id.clone()))
        {
            return Err(OwnerError::BadRequest(
                "assigned agent does not exist in organization",
            ));
        }

        let routine = guard.routines.get_mut(&key).ok_or(OwnerError::Internal)?;
        if let Some(ref name) = mutation.name {
            routine.name = name.clone();
        }
        if let Some(ref cron) = mutation.schedule_cron {
            routine.schedule_cron = cron.clone();
        }
        if let Some(ref prompt) = mutation.prompt_template {
            routine.prompt_template = prompt.clone();
        }
        if let Some(enabled) = mutation.enabled {
            routine.enabled = enabled;
        }
        if let Some(ref project_opt) = mutation.project_id {
            routine.project_id = project_opt.clone();
        }
        if let Some(ref agent_opt) = mutation.assigned_agent_id {
            routine.assigned_agent_id = agent_opt.clone();
        }
        routine.updated_at = Utc::now();
        Ok(true)
    }

    async fn list_product_auto_merge_repos(
        &self,
        org_id: &OrgId,
    ) -> Result<HashMap<ProductId, Vec<String>>, OwnerError> {
        let guard = self.inner.read().await;
        let mut out = HashMap::new();
        for ((p_org, product_id), repos) in &guard.product_auto_merge {
            if p_org == org_id {
                out.insert(product_id.clone(), repos.clone());
            }
        }
        Ok(out)
    }

    async fn mutate_product_policy(
        &self,
        org_id: &OrgId,
        product_id: &ProductId,
        mutation: &ProductPolicyMutation,
    ) -> Result<Option<(ProductPolicy, Vec<String>)>, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (org_id.clone(), product_id.clone());
        let Some(product_record) = guard.products.get(&key) else {
            return Ok(None);
        };
        if product_record.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot update policy of an archived product",
            ));
        }
        let Some(existing) = guard.product_policies.get(&key).cloned() else {
            return Ok(None);
        };
        let existing_auto_merge = guard
            .product_auto_merge
            .get(&key)
            .cloned()
            .unwrap_or_default();

        let (updated_policy, next_auto_merge) =
            merge_locked_product_policy(existing, existing_auto_merge, mutation)?;

        // Verify existing child project scopes still narrow the updated product policy.
        for ((g_org, _), project_scope) in &guard.project_scopes {
            if g_org == org_id && project_scope.product_id() == product_id {
                project_scope
                    .validate_against_product(&updated_policy)
                    .map_err(|_| {
                        OwnerError::Conflict(
                            "product policy update would invalidate an existing child project scope",
                        )
                    })?;
            }
        }

        guard
            .product_policies
            .insert(key.clone(), updated_policy.clone());
        guard
            .product_auto_merge
            .insert(key, next_auto_merge.clone());
        Ok(Some((updated_policy, next_auto_merge)))
    }

    async fn list_linear_mappings_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<LinearTeamStatusMapping>, OwnerError> {
        let guard = self.inner.read().await;
        let mut out = Vec::new();
        for ((m_org, _), list) in &guard.linear_mappings {
            if m_org == org_id {
                out.extend(list.iter().cloned());
            }
        }
        out.sort_by(|a, b| {
            (a.team_id.as_str(), a.stage.as_str()).cmp(&(b.team_id.as_str(), b.stage.as_str()))
        });
        Ok(out)
    }

    async fn replace_linear_mappings_for_team(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        mappings: &[LinearTeamStatusMapping],
    ) -> Result<(), OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (org_id.clone(), team_id.clone());
        if !guard.teams.contains_key(&key) {
            return Err(OwnerError::NotFound("team not found in organization"));
        }
        guard.linear_mappings.insert(key, mappings.to_vec());
        Ok(())
    }

    async fn list_chat_sessions_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<AgentChatSessionRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut sessions: Vec<AgentChatSessionRecord> = guard
            .chat_sessions
            .iter()
            .filter(|((s_org, _), _)| s_org == org_id)
            .map(|(_, session)| {
                let mut rec = session.clone();
                rec.pending_approval_count = count_pending_chat_approvals(&guard, org_id, &rec.id);
                rec.pending_question_count = count_pending_chat_questions(&guard, org_id, &rec.id);
                rec
            })
            .collect();
        sessions.sort_by(|a, b| {
            b.pinned
                .cmp(&a.pinned)
                .then_with(|| b.last_message_at.cmp(&a.last_message_at))
                .then_with(|| b.id.cmp(&a.id))
        });
        Ok(sessions)
    }

    async fn get_chat_session(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<Option<AgentChatSessionRecord>, OwnerError> {
        let guard = self.inner.read().await;
        Ok(guard
            .chat_sessions
            .get(&(org_id.clone(), session_id.clone()))
            .cloned()
            .map(|mut rec| {
                rec.pending_approval_count =
                    count_pending_chat_approvals(&guard, org_id, session_id);
                rec.pending_question_count =
                    count_pending_chat_questions(&guard, org_id, session_id);
                rec
            }))
    }

    async fn list_chat_messages_for_session(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<Vec<AgentChatMessageRecord>, OwnerError> {
        #[cfg(test)]
        self.check_failure("list_chat_messages_for_session")?;
        let guard = self.inner.read().await;
        let mut messages = guard
            .chat_messages
            .get(&(org_id.clone(), session_id.clone()))
            .cloned()
            .unwrap_or_default();
        messages.sort_by_key(|m| m.seq);
        Ok(messages)
    }

    async fn list_chat_messages_page(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        limit: usize,
        before_seq: Option<i64>,
    ) -> Result<(Vec<AgentChatMessageRecord>, bool), OwnerError> {
        let guard = self.inner.read().await;
        let mut messages: Vec<AgentChatMessageRecord> = guard
            .chat_messages
            .get(&(org_id.clone(), session_id.clone()))
            .map(|list| {
                list.iter()
                    .filter(|m| before_seq.is_none_or(|cursor| m.seq < cursor))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        messages.sort_by_key(|a| std::cmp::Reverse(a.seq));
        let has_more = messages.len() > limit;
        messages.truncate(limit);
        messages.reverse();
        Ok((messages, has_more))
    }

    async fn create_chat_session(
        &self,
        input: &NewChatSessionInput,
    ) -> Result<AgentChatSessionRecord, OwnerError> {
        validate_chat_scope_binding(
            input.scope_kind,
            input.product_id.as_ref(),
            input.project_id.as_ref(),
            input.ticket_id.as_ref(),
        )
        .map_err(|_| OwnerError::BadRequest("invalid chat session scope binding"))?;
        let title = validate_chat_session_title(&input.title)
            .map_err(|_| OwnerError::BadRequest("invalid chat session title"))?;
        let parsed_repo = match input.repository.as_deref() {
            Some(raw) => {
                if input.product_id.is_none() {
                    return Err(OwnerError::BadRequest(
                        "repository binding requires a product-scoped, project-scoped, or ticket-scoped chat session",
                    ));
                }
                Some(RepoIdentifier::parse(raw.trim()).map_err(|_| {
                    OwnerError::BadRequest("repository must use canonical `<owner>/<repo>` format")
                })?)
            }
            None => None,
        };
        let validated_base_ref = match input.base_ref.as_deref() {
            Some(raw) => {
                if parsed_repo.is_none() {
                    return Err(OwnerError::BadRequest(
                        "base_ref requires repository to be specified",
                    ));
                }
                Some(
                    validate_chat_base_ref(raw)
                        .map_err(|_| OwnerError::BadRequest("invalid chat base_ref"))?,
                )
            }
            None => None,
        };

        let mut guard = self.inner.write().await;
        if !guard.organizations.contains_key(&input.org_id) {
            return Err(OwnerError::NotFound("organization not found"));
        }

        if let Some(ref product_id) = input.product_id {
            let Some(product_rec) = guard
                .products
                .get(&(input.org_id.clone(), product_id.clone()))
            else {
                return Err(OwnerError::NotFound("product not found in organization"));
            };
            if product_rec.product.status().is_archived() {
                return Err(OwnerError::Conflict(
                    "cannot create chat session under an archived product",
                ));
            }
            if let Some(ref repo) = parsed_repo {
                let Some(policy) = guard
                    .product_policies
                    .get(&(input.org_id.clone(), product_id.clone()))
                else {
                    return Err(OwnerError::Forbidden(
                        "repository is not permitted because no product policy is configured",
                    ));
                };
                if !policy.scope.repositories().contains(repo) {
                    return Err(OwnerError::Forbidden(
                        "repository is not permitted by product policy",
                    ));
                }
            }
        }

        let Some(agent) = guard
            .agents
            .get(&(input.org_id.clone(), input.agent_id.clone()))
        else {
            return Err(OwnerError::NotFound("agent not found in organization"));
        };
        if agent.status() == AgentStatus::Disabled {
            return Err(OwnerError::Conflict(
                "cannot create chat session with a disabled agent",
            ));
        }
        if let Some(requested_override) = input.autonomy_override {
            super::validate_runtime_chat_autonomy(agent.runtime(), requested_override)?;
            validate_session_autonomy_override(agent.chat_autonomy_mode(), requested_override)
                .map_err(|_| {
                    OwnerError::Forbidden(
                        "chat session autonomy_override cannot exceed the agent's chat_autonomy_mode",
                    )
                })?;
        }

        if let Some(ref project_id) = input.project_id {
            let Some(project) = guard
                .projects
                .get(&(input.org_id.clone(), project_id.clone()))
            else {
                return Err(OwnerError::NotFound("project not found in organization"));
            };
            if input.product_id.as_ref() != Some(&project.product_id) {
                return Err(OwnerError::Conflict(
                    "project does not belong to the specified product",
                ));
            }
            if let Some(ref repo) = parsed_repo
                && let Some(scope) = guard
                    .project_scopes
                    .get(&(input.org_id.clone(), project_id.clone()))
                && !scope.scope().repositories().contains(repo)
            {
                return Err(OwnerError::Forbidden(
                    "repository is not permitted by project scope",
                ));
            }
        }

        if let Some(ref ticket_id) = input.ticket_id {
            let Some(ticket) = guard
                .tickets
                .get(&(input.org_id.clone(), ticket_id.clone()))
            else {
                return Err(OwnerError::NotFound("ticket not found in organization"));
            };
            if input.product_id.as_ref() != Some(&ticket.product_id)
                || input.project_id.as_ref() != Some(&ticket.project_id)
            {
                return Err(OwnerError::Conflict(
                    "ticket does not belong to the specified product and project",
                ));
            }
        }

        let key = (input.org_id.clone(), input.id.clone());
        if guard.chat_sessions.keys().any(|(_, id)| id == &input.id) {
            return Err(OwnerError::Conflict("chat session already exists"));
        }

        let now = Utc::now();
        let record = AgentChatSessionRecord {
            id: input.id.clone(),
            org_id: input.org_id.clone(),
            agent_id: input.agent_id.clone(),
            scope_kind: input.scope_kind,
            product_id: input.product_id.clone(),
            project_id: input.project_id.clone(),
            ticket_id: input.ticket_id.clone(),
            title,
            pinned: input.pinned,
            status: ChatSessionStatus::Active,
            snoozed_until: None,
            last_read_seq: 0,
            latest_event_seq: 0,
            needs_attention: false,
            pending_approval_count: 0,
            pending_question_count: 0,
            repository: parsed_repo.map(|r| r.as_str().to_string()),
            base_ref: validated_base_ref,
            worktree_path: None,
            autonomy_override: input.autonomy_override,
            message_count: 0,
            last_message_preview: None,
            created_at: now,
            updated_at: now,
            last_message_at: now,
        };
        guard.chat_sessions.insert(key.clone(), record.clone());
        guard.chat_messages.entry(key.clone()).or_default();
        guard.chat_turns.entry(key.clone()).or_default();
        guard.chat_events.entry(key).or_default();
        Ok(record)
    }

    async fn mutate_chat_session(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        mutation: &ChatSessionMutation,
    ) -> Result<Option<AgentChatSessionRecord>, OwnerError> {
        let next_title = match mutation.title.as_deref() {
            Some(raw) => Some(
                validate_chat_session_title(raw)
                    .map_err(|_| OwnerError::BadRequest("invalid chat session title"))?,
            ),
            None => None,
        };

        let mut guard = self.inner.write().await;
        let key = (org_id.clone(), session_id.clone());
        let (product_id, agent_id) = match guard.chat_sessions.get(&key) {
            Some(existing) => (existing.product_id.clone(), existing.agent_id.clone()),
            None => return Ok(None),
        };

        if let Some(ref pid) = product_id {
            let Some(product_rec) = guard.products.get(&(org_id.clone(), pid.clone())) else {
                return Err(OwnerError::NotFound("product not found in organization"));
            };
            if product_rec.product.status().is_archived() && !mutation.is_defensive_archive_only() {
                return Err(OwnerError::Conflict(
                    "cannot modify chat sessions under an archived product except to archive them",
                ));
            }
        }

        if let Some(Some(requested_override)) = mutation.autonomy_override {
            let Some(agent) = guard.agents.get(&(org_id.clone(), agent_id)) else {
                return Err(OwnerError::NotFound("agent not found in organization"));
            };
            super::validate_runtime_chat_autonomy(agent.runtime(), requested_override)?;
            validate_session_autonomy_override(agent.chat_autonomy_mode(), requested_override)
                .map_err(|_| {
                    OwnerError::Forbidden(
                        "chat session autonomy_override cannot exceed the agent's chat_autonomy_mode",
                    )
                })?;
        }

        let Some(session) = guard.chat_sessions.get_mut(&key) else {
            return Ok(None);
        };
        if let Some(title) = next_title {
            session.title = title;
        }
        if let Some(pinned) = mutation.pinned {
            session.pinned = pinned;
        }
        if let Some(status) = mutation.status {
            session.status = status;
        }
        if let Some(snoozed_until) = mutation.snoozed_until {
            session.snoozed_until = snoozed_until;
        }
        if let Some(needs_attention) = mutation.needs_attention {
            session.needs_attention = needs_attention;
        }
        if let Some(autonomy_override) = mutation.autonomy_override {
            session.autonomy_override = autonomy_override;
        }
        session.updated_at = Utc::now();
        let mut updated = session.clone();
        updated.pending_approval_count = count_pending_chat_approvals(&guard, org_id, session_id);
        updated.pending_question_count = count_pending_chat_questions(&guard, org_id, session_id);
        Ok(Some(updated))
    }

    async fn append_owner_chat_message(
        &self,
        input: &AppendChatMessageInput,
    ) -> Result<(AgentChatSessionRecord, AgentChatMessageRecord), OwnerError> {
        let content = validate_chat_message_content(&input.content)
            .map_err(|_| OwnerError::BadRequest("invalid chat message content"))?;

        let mut guard = self.inner.write().await;
        let key = (input.org_id.clone(), input.session_id.clone());
        let (product_id, agent_id, session_status) = match guard.chat_sessions.get(&key) {
            Some(s) => (s.product_id.clone(), s.agent_id.clone(), s.status),
            None => return Err(OwnerError::NotFound("chat session not found")),
        };

        if let Some(ref pid) = product_id {
            let Some(product_rec) = guard.products.get(&(input.org_id.clone(), pid.clone())) else {
                return Err(OwnerError::NotFound("product not found in organization"));
            };
            if product_rec.product.status().is_archived() {
                return Err(OwnerError::Conflict(
                    "cannot post messages to a chat session under an archived product",
                ));
            }
        }

        if session_status.is_archived() {
            return Err(OwnerError::Conflict(
                "cannot post messages to an archived chat session",
            ));
        }

        let Some(agent) = guard.agents.get(&(input.org_id.clone(), agent_id)) else {
            return Err(OwnerError::NotFound("agent not found in organization"));
        };
        if agent.status() == AgentStatus::Disabled {
            return Err(OwnerError::Conflict(
                "cannot post messages to a disabled agent",
            ));
        }

        if guard
            .chat_messages
            .values()
            .flatten()
            .any(|m| m.id == input.id)
        {
            return Err(OwnerError::Conflict("chat message already exists"));
        }

        let normalized_model = input
            .model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        let now = Utc::now();
        let messages = guard.chat_messages.entry(key.clone()).or_default();
        let seq = messages.last().map(|m| m.seq + 1).unwrap_or(1);
        let msg = AgentChatMessageRecord {
            id: input.id.clone(),
            org_id: input.org_id.clone(),
            session_id: input.session_id.clone(),
            seq,
            role: input.role,
            content: content.clone(),
            model: normalized_model,
            status: input.status,
            created_at: now,
        };
        messages.push(msg.clone());
        let message_count = messages.len() as u64;

        let session = guard
            .chat_sessions
            .get_mut(&key)
            .ok_or(OwnerError::NotFound("chat session not found"))?;
        session.message_count = message_count;
        session.last_message_preview = format_chat_message_preview(&content);
        session.last_message_at = session.last_message_at.max(now);
        session.updated_at = now;
        let mut updated_session = session.clone();
        updated_session.pending_approval_count =
            count_pending_chat_approvals(&guard, &input.org_id, &input.session_id);
        updated_session.pending_question_count =
            count_pending_chat_questions(&guard, &input.org_id, &input.session_id);

        Ok((updated_session, msg))
    }

    async fn append_agent_chat_reply(
        &self,
        input: &AppendChatMessageInput,
    ) -> Result<(AgentChatSessionRecord, AgentChatMessageRecord), OwnerError> {
        let content = validate_chat_message_content(&input.content)
            .map_err(|_| OwnerError::BadRequest("invalid chat message content"))?;

        let mut guard = self.inner.write().await;
        let key = (input.org_id.clone(), input.session_id.clone());
        if !guard.chat_sessions.contains_key(&key) {
            return Err(OwnerError::NotFound("chat session not found"));
        }

        if guard
            .chat_messages
            .values()
            .flatten()
            .any(|m| m.id == input.id)
        {
            return Err(OwnerError::Conflict("chat message already exists"));
        }

        let normalized_model = input
            .model
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        let now = Utc::now();
        let messages = guard.chat_messages.entry(key.clone()).or_default();
        let seq = messages.last().map(|m| m.seq + 1).unwrap_or(1);
        let msg = AgentChatMessageRecord {
            id: input.id.clone(),
            org_id: input.org_id.clone(),
            session_id: input.session_id.clone(),
            seq,
            role: input.role,
            content: content.clone(),
            model: normalized_model,
            status: input.status,
            created_at: now,
        };
        messages.push(msg.clone());
        let message_count = messages.len() as u64;

        let session = guard
            .chat_sessions
            .get_mut(&key)
            .ok_or(OwnerError::NotFound("chat session not found"))?;
        session.message_count = message_count;
        session.last_message_preview = format_chat_message_preview(&content);
        session.last_message_at = session.last_message_at.max(now);
        session.updated_at = now;
        let mut updated_session = session.clone();
        updated_session.pending_approval_count =
            count_pending_chat_approvals(&guard, &input.org_id, &input.session_id);
        updated_session.pending_question_count =
            count_pending_chat_questions(&guard, &input.org_id, &input.session_id);

        Ok((updated_session, msg))
    }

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
    > {
        let content = validate_chat_message_content(&input.content)
            .map_err(|_| OwnerError::BadRequest("invalid chat message content"))?;

        let mut guard = self.inner.write().await;
        let key = (input.org_id.clone(), input.session_id.clone());
        let (product_id, agent_id, session_status) = match guard.chat_sessions.get(&key) {
            Some(s) => (s.product_id.clone(), s.agent_id.clone(), s.status),
            None => return Err(OwnerError::NotFound("chat session not found")),
        };

        if let Some(ref pid) = product_id {
            let Some(product_rec) = guard.products.get(&(input.org_id.clone(), pid.clone())) else {
                return Err(OwnerError::NotFound("product not found in organization"));
            };
            if product_rec.product.status().is_archived() {
                return Err(OwnerError::Conflict(
                    "cannot post turns to a chat session under an archived product",
                ));
            }
        }
        if session_status.is_archived() {
            return Err(OwnerError::Conflict(
                "cannot post turns to an archived chat session",
            ));
        }
        let Some(agent) = guard.agents.get(&(input.org_id.clone(), agent_id)) else {
            return Err(OwnerError::NotFound("agent not found in organization"));
        };
        if agent.status() == AgentStatus::Disabled {
            return Err(OwnerError::Conflict(
                "cannot post turns to a disabled agent",
            ));
        }

        if guard
            .chat_messages
            .values()
            .flatten()
            .any(|m| m.id == input.owner_message_id)
        {
            return Err(OwnerError::Conflict("chat message already exists"));
        }
        if guard
            .chat_turns
            .values()
            .flatten()
            .any(|t| t.id == input.turn_id)
        {
            return Err(OwnerError::Conflict("chat turn already exists"));
        }

        let now = Utc::now();
        let messages = guard.chat_messages.entry(key.clone()).or_default();
        let msg_seq = messages.last().map(|m| m.seq + 1).unwrap_or(1);
        let owner_msg = AgentChatMessageRecord {
            id: input.owner_message_id.clone(),
            org_id: input.org_id.clone(),
            session_id: input.session_id.clone(),
            seq: msg_seq,
            role: ChatMessageRole::Owner,
            content: content.clone(),
            model: None,
            status: ChatMessageStatus::Completed,
            created_at: now,
        };
        messages.push(owner_msg.clone());
        let message_count = messages.len() as u64;

        let turns = guard.chat_turns.entry(key.clone()).or_default();
        let turn_seq = turns.last().map(|t| t.turn_seq + 1).unwrap_or(1);
        let completed_at = input.initial_status.is_terminal().then_some(now);
        let started_at = matches!(
            input.initial_status,
            ChatTurnStatus::Running | ChatTurnStatus::Completed
        )
        .then_some(now);
        let turn = AgentChatTurnRecord {
            id: input.turn_id.clone(),
            org_id: input.org_id.clone(),
            session_id: input.session_id.clone(),
            turn_seq,
            claim_generation: 0,
            interrupt_requested_at: None,
            interrupt_reason: None,
            mode: input.mode,
            status: input.initial_status,
            owner_message_id: Some(input.owner_message_id.clone()),
            agent_message_id: None,
            checkpoint_ref: None,
            error_summary: None,
            created_at: now,
            started_at,
            leased_until: None,
            completed_at,
        };
        turns.push(turn.clone());

        let session = guard
            .chat_sessions
            .get_mut(&key)
            .ok_or(OwnerError::NotFound("chat session not found"))?;
        session.message_count = message_count;
        session.last_message_preview = format_chat_message_preview(&content);
        session.last_message_at = session.last_message_at.max(now);
        session.updated_at = now;
        let mut updated_session = session.clone();
        updated_session.pending_approval_count =
            count_pending_chat_approvals(&guard, &input.org_id, &input.session_id);
        updated_session.pending_question_count =
            count_pending_chat_questions(&guard, &input.org_id, &input.session_id);

        Ok((updated_session, owner_msg, turn))
    }

    async fn list_chat_turns_for_session(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<Vec<AgentChatTurnRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut turns = guard
            .chat_turns
            .get(&(org_id.clone(), session_id.clone()))
            .cloned()
            .unwrap_or_default();
        turns.sort_by_key(|t| t.turn_seq);
        Ok(turns)
    }

    async fn list_chat_turns_page(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        limit: usize,
        before_turn_seq: Option<i64>,
    ) -> Result<(Vec<AgentChatTurnRecord>, bool), OwnerError> {
        let guard = self.inner.read().await;
        let mut turns: Vec<AgentChatTurnRecord> = guard
            .chat_turns
            .get(&(org_id.clone(), session_id.clone()))
            .map(|list| {
                list.iter()
                    .filter(|t| before_turn_seq.is_none_or(|cursor| t.turn_seq < cursor))
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        turns.sort_by_key(|a| std::cmp::Reverse(a.turn_seq));
        let has_more = turns.len() > limit;
        turns.truncate(limit);
        turns.reverse();
        Ok((turns, has_more))
    }

    async fn list_active_chat_turns(&self) -> Result<Vec<AgentChatTurnRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut active: Vec<AgentChatTurnRecord> = guard
            .chat_turns
            .values()
            .flatten()
            .filter(|t| t.status.is_active())
            .cloned()
            .collect();
        active.sort_by(|a, b| {
            a.org_id
                .as_str()
                .cmp(b.org_id.as_str())
                .then_with(|| a.session_id.as_str().cmp(b.session_id.as_str()))
                .then_with(|| a.turn_seq.cmp(&b.turn_seq))
        });
        Ok(active)
    }

    async fn list_active_chat_turns_with_context_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ActiveChatTurnContext>, OwnerError> {
        let guard = self.inner.read().await;
        let mut active = Vec::new();
        for ((key_org_id, session_id), turns) in &guard.chat_turns {
            if key_org_id != org_id {
                continue;
            }
            let Some(session) = guard
                .chat_sessions
                .get(&(org_id.clone(), session_id.clone()))
            else {
                continue;
            };
            let session_is_active = session.status == ChatSessionStatus::Active;
            for turn in turns {
                let is_live = turn.status == ChatTurnStatus::Running
                    || (turn.status == ChatTurnStatus::Queued && session_is_active);
                if turn.org_id != *org_id || !is_live {
                    continue;
                }
                active.push(ActiveChatTurnContext {
                    turn: turn.clone(),
                    agent_id: session.agent_id.clone(),
                    session_title: session.title.clone(),
                    project_id: session.project_id.clone(),
                    ticket_id: session.ticket_id.clone(),
                });
            }
        }
        active.sort_by(|a, b| {
            a.turn
                .session_id
                .as_str()
                .cmp(b.turn.session_id.as_str())
                .then_with(|| a.turn.turn_seq.cmp(&b.turn.turn_seq))
        });
        Ok(active)
    }

    async fn get_chat_turn(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
    ) -> Result<Option<AgentChatTurnRecord>, OwnerError> {
        let guard = self.inner.read().await;
        Ok(guard
            .chat_turns
            .get(&(org_id.clone(), session_id.clone()))
            .and_then(|turns| turns.iter().find(|t| &t.id == turn_id))
            .cloned())
    }

    async fn claim_next_queued_chat_turn(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<ClaimNextChatTurnResult, OwnerError> {
        #[cfg(test)]
        self.check_failure("claim_next_queued_chat_turn")?;
        let mut guard = self.inner.write().await;
        let key = (org_id.clone(), session_id.clone());
        let Some(session) = guard.chat_sessions.get(&key).cloned() else {
            return Ok(ClaimNextChatTurnResult::default());
        };

        let mut blocked_reason: Option<&'static str> = None;
        if let Some(ref pid) = session.product_id {
            match guard.products.get(&(org_id.clone(), pid.clone())) {
                Some(rec) if rec.product.status().is_archived() => {
                    blocked_reason = Some("cannot execute queued turn under an archived product");
                }
                None => {
                    blocked_reason = Some("cannot execute queued turn: product no longer exists");
                }
                Some(_) => {}
            }
        }
        if blocked_reason.is_none() && session.status != ChatSessionStatus::Active {
            blocked_reason = Some("cannot execute queued turn on an archived chat session");
        }
        if blocked_reason.is_none() {
            match guard
                .agents
                .get(&(org_id.clone(), session.agent_id.clone()))
            {
                Some(agent) if agent.status() == AgentStatus::Disabled => {
                    blocked_reason = Some("cannot execute queued turn with a disabled agent");
                }
                None => {
                    blocked_reason = Some("cannot execute queued turn: agent no longer exists");
                }
                Some(_) => {}
            }
        }

        let Some(turns) = guard.chat_turns.get_mut(&key) else {
            return Ok(ClaimNextChatTurnResult::default());
        };
        if let Some(reason) = blocked_reason {
            let now = Utc::now();
            let mut interrupted = Vec::new();
            for t in turns
                .iter_mut()
                .filter(|t| t.status == ChatTurnStatus::Queued)
            {
                t.status = ChatTurnStatus::Interrupted;
                if t.error_summary.is_none() {
                    t.error_summary = Some(reason.to_string());
                }
                if t.completed_at.is_none() {
                    t.completed_at = Some(now);
                }
                interrupted.push(t.clone());
            }
            interrupted.sort_by_key(|t| t.turn_seq);
            let interrupted = interrupted
                .into_iter()
                .map(|turn| {
                    let event = insert_chat_event(&mut guard, &terminal_chat_event(&turn, None));
                    (turn, event)
                })
                .collect();
            return Ok(ClaimNextChatTurnResult {
                claimed: None,
                interrupted,
            });
        }

        if turns.iter().any(|t| t.status == ChatTurnStatus::Running) {
            return Ok(ClaimNextChatTurnResult::default());
        }
        let Some(next) = turns
            .iter_mut()
            .filter(|t| t.status == ChatTurnStatus::Queued)
            .min_by_key(|t| t.turn_seq)
        else {
            return Ok(ClaimNextChatTurnResult::default());
        };
        next.claim_generation += 1;
        next.status = ChatTurnStatus::Running;
        let now = Utc::now();
        next.started_at = Some(now);
        next.leased_until = Some(now + super::backend::CHAT_LEASE);
        #[cfg(test)]
        if let Some(flag) = self.claim_shutdown.lock().unwrap().take() {
            flag.store(true, std::sync::atomic::Ordering::SeqCst);
        }
        Ok(ClaimNextChatTurnResult {
            claimed: Some(next.clone()),
            interrupted: Vec::new(),
        })
    }

    async fn request_chat_turn_interrupt(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<AgentChatTurnRecord, OwnerError> {
        #[cfg(test)]
        self.check_failure("request_chat_turn_interrupt")?;
        let mut guard = self.inner.write().await;
        let turn = guard
            .chat_turns
            .get_mut(&(org_id.clone(), session_id.clone()))
            .and_then(|turns| turns.iter_mut().find(|t| &t.id == turn_id))
            .ok_or(OwnerError::NotFound("chat turn not found"))?;
        #[cfg(test)]
        if let Some(status) = self.close_before_interrupt.lock().unwrap().take() {
            turn.status = status;
            turn.leased_until = None;
        }
        #[cfg(test)]
        if self.requeue_races.load(std::sync::atomic::Ordering::SeqCst) > 0 {
            turn.status = ChatTurnStatus::Queued;
        }
        if turn.status != ChatTurnStatus::Running {
            return Err(OwnerError::Conflict(super::backend::CHAT_TURN_NOT_RUNNING));
        }
        if turn.interrupt_requested_at.is_none() {
            turn.interrupt_requested_at = Some(Utc::now());
            turn.interrupt_reason = Some(reason.to_string());
        }
        Ok(turn.clone())
    }

    async fn renew_chat_turn_lease(
        &self,
        claim: &AgentChatTurnRecord,
    ) -> Result<ChatLeaseRenewal, OwnerError> {
        #[cfg(test)]
        self.check_failure("renew_chat_turn_lease")?;
        let mut guard = self.inner.write().await;
        let now = Utc::now();
        let Some(turn) = guard
            .chat_turns
            .get_mut(&(claim.org_id.clone(), claim.session_id.clone()))
            .and_then(|turns| turns.iter_mut().find(|t| t.id == claim.id))
            .filter(|t| {
                t.status == ChatTurnStatus::Running
                    && t.claim_generation == claim.claim_generation
                    && t.leased_until.is_some_and(|until| until > now)
            })
        else {
            return Ok(ChatLeaseRenewal::Lost);
        };
        turn.leased_until = Some(now + super::backend::CHAT_LEASE);
        Ok(match turn.interrupt_requested_at {
            Some(_) => ChatLeaseRenewal::InterruptRequested(
                turn.interrupt_reason
                    .clone()
                    .unwrap_or_else(|| "Interrupted by owner".into()),
            ),
            None => ChatLeaseRenewal::Renewed,
        })
    }

    async fn requeue_claimed_chat_turn(
        &self,
        claim: &AgentChatTurnRecord,
    ) -> Result<bool, OwnerError> {
        let mut guard = self.inner.write().await;
        let Some(turn) = guard
            .chat_turns
            .get_mut(&(claim.org_id.clone(), claim.session_id.clone()))
            .and_then(|turns| turns.iter_mut().find(|t| t.id == claim.id))
            .filter(|t| {
                t.status == ChatTurnStatus::Running
                    && t.claim_generation == claim.claim_generation
                    && t.interrupt_requested_at.is_none()
                    && t.leased_until.is_some()
            })
        else {
            return Ok(false);
        };
        turn.status = ChatTurnStatus::Queued;
        turn.started_at = None;
        turn.leased_until = None;
        Ok(true)
    }

    async fn complete_chat_turn_with_effects(
        &self,
        input: &CompleteChatTurnInput,
        only_if_orphaned: bool,
        claim_generation: Option<i64>,
        effects: &ChatTurnEffects,
    ) -> Result<(CompleteChatTurnResult, Vec<AgentChatEventRecord>), OwnerError> {
        #[cfg(test)]
        self.check_failure("complete_chat_turn_checked")?;
        #[cfg(test)]
        if let Some(commits) = self.failing_chat_commits.lock().unwrap().as_mut() {
            commits.attempts.push(input.clone());
            if commits.attempts.len() <= commits.failures {
                return Err((commits.error)());
            }
        }
        if !input.status.is_terminal() {
            return Err(OwnerError::BadRequest(
                "chat turn completion status must be terminal",
            ));
        }

        let mut guard = self.inner.write().await;
        let key = (input.org_id.clone(), input.session_id.clone());
        if !guard.chat_sessions.contains_key(&key) {
            return Err(OwnerError::NotFound("chat session not found"));
        }

        // Verify turn existence and non-terminal state BEFORE inserting any agent message.
        let turn_idx = guard
            .chat_turns
            .get(&key)
            .and_then(|turns| turns.iter().position(|t| t.id == input.turn_id))
            .ok_or(OwnerError::NotFound("chat turn not found"))?;
        let current = &guard.chat_turns[&key][turn_idx];
        if only_if_orphaned
            && (current.status != ChatTurnStatus::Running
                || current.leased_until.is_some_and(|until| until > Utc::now()))
        {
            return Err(OwnerError::Conflict(super::backend::CHAT_TURN_NOT_ORPHANED));
        }
        if current.status.is_terminal() {
            return Err(OwnerError::Conflict(super::backend::CHAT_TURN_FINALIZED));
        }

        let now = Utc::now();
        if let Some(generation) = claim_generation
            && (current.status != ChatTurnStatus::Running
                || current.claim_generation != generation
                || current.leased_until.is_none_or(|until| until <= now))
        {
            return Err(OwnerError::Conflict(super::backend::CHAT_CLAIM_LOST));
        }
        let provider_stopped = input.status == ChatTurnStatus::Interrupted;
        let interrupted = current.interrupt_requested_at.map(|_| {
            input.interrupted(
                current
                    .interrupt_reason
                    .clone()
                    .unwrap_or_else(|| "Interrupted by owner".into()),
            )
        });
        let input = interrupted.as_ref().unwrap_or(input);
        let mut inserted_msg: Option<AgentChatMessageRecord> = None;
        let mut preview_content: Option<String> = None;

        if let Some(ref msg_in) = input.agent_message {
            let content = validate_chat_message_content(&msg_in.content)
                .map_err(|_| OwnerError::BadRequest("invalid chat message content"))?;
            if guard
                .chat_messages
                .values()
                .flatten()
                .any(|m| m.id == msg_in.id)
            {
                return Err(OwnerError::Conflict("chat message already exists"));
            }
            let normalized_model = msg_in
                .model
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
            let messages = guard.chat_messages.entry(key.clone()).or_default();
            let seq = messages.last().map(|m| m.seq + 1).unwrap_or(1);
            let msg = AgentChatMessageRecord {
                id: msg_in.id.clone(),
                org_id: input.org_id.clone(),
                session_id: input.session_id.clone(),
                seq,
                role: msg_in.role,
                content: content.clone(),
                model: normalized_model,
                status: msg_in.status,
                created_at: now,
            };
            messages.push(msg.clone());
            inserted_msg = Some(msg);
            preview_content = Some(content);
        }

        let message_count = guard
            .chat_messages
            .get(&key)
            .map(|m| m.len() as u64)
            .unwrap_or(0);

        let clean_cp = input
            .checkpoint_ref
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let turns = guard
            .chat_turns
            .get_mut(&key)
            .ok_or(OwnerError::NotFound("chat turn not found"))?;
        let turn = &mut turns[turn_idx];
        turn.status = input.status;
        turn.leased_until = None;
        if let Some(ref msg) = inserted_msg {
            turn.agent_message_id = Some(msg.id.clone());
        }
        if let Some(cp) = clean_cp {
            turn.checkpoint_ref = Some(cp);
        }
        turn.error_summary = input
            .error_summary
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        turn.completed_at = Some(now);
        let updated_turn = turn.clone();

        let mut preceding = Vec::new();
        if interrupted.is_none() {
            match &effects.runtime_handle {
                ChatHandleUpdate::Unchanged => {}
                ChatHandleUpdate::Upsert(handle) => {
                    guard
                        .chat_runtime_handles
                        .insert(key.clone(), handle.clone());
                }
                ChatHandleUpdate::Delete => {
                    guard.chat_runtime_handles.remove(&key);
                }
            }
        }
        // Matches the checkpoint kept by `CompleteChatTurnInput::interrupted`.
        if interrupted.is_none() || provider_stopped {
            for event in effects.events_for(&updated_turn) {
                preceding.push(insert_chat_event(&mut guard, &event));
            }
        }
        let event = insert_chat_event(
            &mut guard,
            &terminal_chat_event(&updated_turn, inserted_msg.as_ref()),
        );
        let session = guard
            .chat_sessions
            .get_mut(&key)
            .ok_or(OwnerError::NotFound("chat session not found"))?;
        session.message_count = message_count;
        if let Some(ref preview) = preview_content {
            session.last_message_preview = format_chat_message_preview(preview);
            session.last_message_at = session.last_message_at.max(now);
        }
        if input.mark_needs_attention {
            session.needs_attention = true;
        }
        session.updated_at = now;
        let mut updated_session = session.clone();
        updated_session.pending_approval_count =
            count_pending_chat_approvals(&guard, &input.org_id, &input.session_id);
        updated_session.pending_question_count =
            count_pending_chat_questions(&guard, &input.org_id, &input.session_id);

        Ok((
            (updated_session, updated_turn, inserted_msg, event),
            preceding,
        ))
    }

    async fn cancel_queued_chat_turn(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<Option<(AgentChatTurnRecord, AgentChatEventRecord)>, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (org_id.clone(), session_id.clone());
        let Some(turns) = guard.chat_turns.get_mut(&key) else {
            return Ok(None);
        };
        let Some(turn) = turns.iter_mut().find(|t| &t.id == turn_id) else {
            return Ok(None);
        };
        #[cfg(test)]
        if self.requeue_races.load(std::sync::atomic::Ordering::SeqCst) > 0 {
            self.requeue_races
                .fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
            turn.status = ChatTurnStatus::Running;
        }
        if turn.status != ChatTurnStatus::Queued {
            return Ok(None);
        }
        let now = Utc::now();
        turn.status = ChatTurnStatus::Interrupted;
        turn.error_summary = Some(reason.trim().to_string()).filter(|s| !s.is_empty());
        turn.completed_at = Some(now);
        let turn = turn.clone();
        let event = insert_chat_event(&mut guard, &terminal_chat_event(&turn, None));
        Ok(Some((turn, event)))
    }

    async fn append_chat_event(
        &self,
        input: &AppendChatEventInput,
    ) -> Result<AgentChatEventRecord, OwnerError> {
        #[cfg(test)]
        self.check_failure("append_chat_event")?;
        let trimmed_event_type = input.event_type.trim();
        if trimmed_event_type.is_empty() || trimmed_event_type.contains('\0') {
            return Err(OwnerError::BadRequest(
                "chat event_type must be a non-empty valid string",
            ));
        }
        if !input.payload_json.is_object() {
            return Err(OwnerError::BadRequest(
                "chat event payload_json must be a JSON object",
            ));
        }
        let mut guard = self.inner.write().await;
        let key = (input.org_id.clone(), input.session_id.clone());
        if !guard.chat_sessions.contains_key(&key) {
            return Err(OwnerError::NotFound("chat session not found"));
        }
        if let Some(ref turn_id) = input.turn_id {
            let turn = guard
                .chat_turns
                .get(&key)
                .and_then(|turns| turns.iter().find(|t| &t.id == turn_id))
                .ok_or(OwnerError::NotFound("chat turn not found"))?;
            if turn.status.is_terminal() {
                return Err(OwnerError::Conflict(super::backend::CHAT_TURN_FINALIZED));
            }
        }
        Ok(insert_chat_event(&mut guard, input))
    }

    async fn list_chat_events_since(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        since_seq: i64,
    ) -> Result<Vec<AgentChatEventRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut events: Vec<AgentChatEventRecord> = guard
            .chat_events
            .get(&(org_id.clone(), session_id.clone()))
            .map(|list| list.iter().filter(|e| e.seq > since_seq).cloned().collect())
            .unwrap_or_default();
        events.sort_by_key(|e| e.seq);
        Ok(events)
    }

    async fn list_chat_events_since_filtered(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        since_seq: i64,
        exclude_historical_deltas: bool,
    ) -> Result<(Vec<AgentChatEventRecord>, i64), OwnerError> {
        let guard = self.inner.read().await;
        let key = (org_id.clone(), session_id.clone());
        let all_events = guard.chat_events.get(&key);
        let max_seq = all_events
            .and_then(|list| list.iter().map(|e| e.seq).max())
            .unwrap_or(0);
        let active_turn_ids: std::collections::HashSet<&ChatTurnId> = if exclude_historical_deltas {
            guard
                .chat_turns
                .get(&key)
                .map(|turns| {
                    turns
                        .iter()
                        .filter(|t| t.status.is_active())
                        .map(|t| &t.id)
                        .collect()
                })
                .unwrap_or_default()
        } else {
            std::collections::HashSet::new()
        };

        let mut events: Vec<AgentChatEventRecord> = all_events
            .map(|list| {
                list.iter()
                    .filter(|e| {
                        if e.seq <= since_seq {
                            return false;
                        }
                        if !exclude_historical_deltas || e.event_type != "delta_text" {
                            return true;
                        }
                        e.turn_id
                            .as_ref()
                            .is_some_and(|tid| active_turn_ids.contains(tid))
                    })
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        events.sort_by_key(|e| e.seq);
        Ok((events, max_seq))
    }

    async fn list_chat_telemetry_events(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<Vec<AgentChatEventRecord>, OwnerError> {
        #[cfg(test)]
        self.check_failure("list_chat_telemetry_events")?;
        let guard = self.inner.read().await;
        let mut events: Vec<AgentChatEventRecord> = guard
            .chat_events
            .get(&(org_id.clone(), session_id.clone()))
            .map(|list| {
                list.iter()
                    .filter(|e| {
                        matches!(
                            e.event_type.as_str(),
                            "context_usage_updated" | "context_compacted" | "sub_agent_updated"
                        )
                    })
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        events.sort_by_key(|e| e.seq);
        Ok(events)
    }

    async fn get_chat_runtime_handle(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<Option<AgentChatRuntimeHandleRecord>, OwnerError> {
        #[cfg(test)]
        self.check_failure("get_chat_runtime_handle")?;
        let guard = self.inner.read().await;
        Ok(guard
            .chat_runtime_handles
            .get(&(org_id.clone(), session_id.clone()))
            .cloned())
    }

    async fn upsert_chat_runtime_handle(
        &self,
        record: &AgentChatRuntimeHandleRecord,
    ) -> Result<(), OwnerError> {
        if !record.handle_json.is_object() {
            return Err(OwnerError::BadRequest(
                "chat runtime handle_json must be a JSON object",
            ));
        }
        let mut guard = self.inner.write().await;
        if guard.fail_chat_runtime_handle_upserts {
            return Err(OwnerError::Internal);
        }
        let key = (record.org_id.clone(), record.session_id.clone());
        if !guard.chat_sessions.contains_key(&key) {
            return Err(OwnerError::NotFound("chat session not found"));
        }
        guard.chat_runtime_handles.insert(key, record.clone());
        Ok(())
    }

    async fn delete_chat_runtime_handle(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<bool, OwnerError> {
        let mut guard = self.inner.write().await;
        Ok(guard
            .chat_runtime_handles
            .remove(&(org_id.clone(), session_id.clone()))
            .is_some())
    }

    async fn mark_chat_session_read(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        read_seq: Option<i64>,
    ) -> Result<Option<AgentChatSessionRecord>, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (org_id.clone(), session_id.clone());
        let latest_seq = guard
            .chat_events
            .get(&key)
            .and_then(|ev| ev.last().map(|e| e.seq))
            .unwrap_or(0);
        let pending_approvals = count_pending_chat_approvals(&guard, org_id, session_id);
        let pending_questions = count_pending_chat_questions(&guard, org_id, session_id);
        let Some(session) = guard.chat_sessions.get_mut(&key) else {
            return Ok(None);
        };
        let target = read_seq.unwrap_or(latest_seq).clamp(0, latest_seq);
        if target > session.last_read_seq {
            session.last_read_seq = target;
        }
        session.latest_event_seq = latest_seq;
        session.pending_approval_count = pending_approvals;
        session.pending_question_count = pending_questions;
        if pending_approvals > 0 || pending_questions > 0 {
            session.needs_attention = true;
        } else if session.last_read_seq >= latest_seq {
            session.needs_attention = false;
        }
        session.updated_at = Utc::now();
        let mut updated = session.clone();
        updated.pending_approval_count = count_pending_chat_approvals(&guard, org_id, session_id);
        updated.pending_question_count = count_pending_chat_questions(&guard, org_id, session_id);
        Ok(Some(updated))
    }

    async fn clear_chat_session_attention_after_approval(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        baseline_seq: i64,
        approval_resolved_seq: i64,
    ) -> Result<Option<AgentChatSessionRecord>, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (org_id.clone(), session_id.clone());
        let events = guard.chat_events.get(&key);
        let latest_seq = events.and_then(|ev| ev.last().map(|e| e.seq)).unwrap_or(0);
        let has_newer_attention = events.is_some_and(|list| {
            list.iter().any(|ev| {
                ev.seq > baseline_seq
                    && ev.seq != approval_resolved_seq
                    && (matches!(
                        ev.event_type.as_str(),
                        "approval_requested"
                            | "question_requested"
                            | "comms_room_closed"
                            | "turn_failed"
                            | "turn_interrupted"
                    ) || (ev.event_type == "approval_resolved"
                        && ev.payload_json.get("approved").and_then(Value::as_bool) == Some(false)))
            })
        });
        let has_intervening_events = events.is_some_and(|list| {
            list.iter()
                .any(|ev| ev.seq > baseline_seq && ev.seq < approval_resolved_seq)
        });
        let pending_approvals = count_pending_chat_approvals(&guard, org_id, session_id);
        let pending_questions = count_pending_chat_questions(&guard, org_id, session_id);
        let Some(session) = guard.chat_sessions.get_mut(&key) else {
            return Ok(None);
        };
        if !has_intervening_events {
            let target = approval_resolved_seq.clamp(0, latest_seq);
            if target > session.last_read_seq {
                session.last_read_seq = target;
            }
        }
        session.latest_event_seq = latest_seq;
        session.pending_approval_count = pending_approvals;
        session.pending_question_count = pending_questions;
        if pending_approvals > 0 || pending_questions > 0 {
            session.needs_attention = true;
        } else if !has_newer_attention {
            session.needs_attention = false;
        }
        session.updated_at = Utc::now();
        Ok(Some(session.clone()))
    }

    async fn clear_chat_session_attention_if_idle(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        answered_seq: i64,
    ) -> Result<Option<AgentChatSessionRecord>, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (org_id.clone(), session_id.clone());
        let Some(last_read_seq) = guard.chat_sessions.get(&key).map(|s| s.last_read_seq) else {
            return Ok(None);
        };
        let events = guard.chat_events.get(&key);
        let latest_seq = events.and_then(|ev| ev.last().map(|e| e.seq)).unwrap_or(0);
        let is_non_counter_attention = |ev: &AgentChatEventRecord| {
            matches!(ev.event_type.as_str(), "turn_failed" | "turn_interrupted")
                || (ev.event_type == "approval_resolved"
                    && ev.payload_json.get("approved").and_then(Value::as_bool) == Some(false))
                || (ev.event_type == "comms_room_closed"
                    && ev
                        .payload_json
                        .get("closed_by_agent_name")
                        .and_then(Value::as_str)
                        .is_some_and(|s| !s.trim().is_empty()))
        };
        let has_newer_attention = events.is_some_and(|list| {
            list.iter().any(|ev| {
                ev.seq > answered_seq
                    && (matches!(
                        ev.event_type.as_str(),
                        "approval_requested" | "question_requested"
                    ) || is_non_counter_attention(ev))
            })
        });
        let has_unread_non_counter_attention = events.is_some_and(|list| {
            list.iter()
                .any(|ev| ev.seq > last_read_seq && is_non_counter_attention(ev))
        });
        let pending_approvals = count_pending_chat_approvals(&guard, org_id, session_id);
        let pending_questions = count_pending_chat_questions(&guard, org_id, session_id);
        let Some(session) = guard.chat_sessions.get_mut(&key) else {
            return Ok(None);
        };
        session.latest_event_seq = latest_seq;
        session.pending_approval_count = pending_approvals;
        session.pending_question_count = pending_questions;
        if pending_approvals > 0 || pending_questions > 0 || has_unread_non_counter_attention {
            session.needs_attention = true;
        } else if !has_newer_attention {
            session.needs_attention = false;
        }
        session.updated_at = Utc::now();
        Ok(Some(session.clone()))
    }

    async fn set_chat_session_worktree_path(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        worktree_path: &str,
    ) -> Result<(), OwnerError> {
        let trimmed = worktree_path.trim();
        if trimmed.is_empty() || trimmed.contains('\0') {
            return Err(OwnerError::BadRequest("invalid worktree_path"));
        }
        let mut guard = self.inner.write().await;
        let key = (org_id.clone(), session_id.clone());
        let Some(session) = guard.chat_sessions.get_mut(&key) else {
            return Err(OwnerError::NotFound("chat session not found"));
        };
        session.worktree_path = Some(trimmed.to_string());
        session.updated_at = Utc::now();
        Ok(())
    }

    async fn list_runtime_provider_configs(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<RuntimeProviderConfigRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut records: Vec<RuntimeProviderConfigRecord> = guard
            .runtime_provider_configs
            .iter()
            .filter(|((oid, _), _)| oid == org_id)
            .map(|(_, rec)| rec.clone())
            .collect();
        records.sort_by(|a, b| {
            runtime_kind_sort_key(a.runtime_kind).cmp(runtime_kind_sort_key(b.runtime_kind))
        });
        Ok(records)
    }

    async fn get_runtime_provider_config(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
    ) -> Result<Option<RuntimeProviderConfigRecord>, OwnerError> {
        let guard = self.inner.read().await;
        Ok(guard
            .runtime_provider_configs
            .get(&(org_id.clone(), runtime_kind))
            .cloned())
    }

    async fn upsert_runtime_provider_config(
        &self,
        record: &RuntimeProviderConfigRecord,
    ) -> Result<RuntimeProviderConfigRecord, OwnerError> {
        if record.mode.trim().is_empty() {
            return Err(OwnerError::BadRequest("provider mode must not be empty"));
        }
        if !record.config_json.is_object() {
            return Err(OwnerError::BadRequest(
                "provider config_json must be a JSON object",
            ));
        }
        if let Some(status) = record.last_status.as_deref()
            && !matches!(
                status,
                "connected" | "auth_required" | "binary_missing" | "unconfigured" | "error"
            )
        {
            return Err(OwnerError::BadRequest(
                "provider last_status is not a recognized status value",
            ));
        }
        match (&record.encrypted_secret_blob, &record.secret_nonce) {
            (None, None) => {}
            (Some(_), Some(nonce)) if nonce.len() == 12 => {}
            _ => {
                return Err(OwnerError::BadRequest(
                    "provider secret ciphertext and 12-byte nonce must be paired",
                ));
            }
        }
        let mut guard = self.inner.write().await;
        if !guard.organizations.contains_key(&record.org_id) {
            return Err(OwnerError::NotFound("organization not found"));
        }
        let key = (record.org_id.clone(), record.runtime_kind);
        let created_at = guard
            .runtime_provider_configs
            .get(&key)
            .map(|existing| existing.created_at)
            .unwrap_or(record.created_at);
        let stored = RuntimeProviderConfigRecord {
            created_at,
            ..record.clone()
        };
        guard.runtime_provider_configs.insert(key, stored.clone());
        Ok(stored)
    }

    async fn list_all_runtime_provider_configs(
        &self,
    ) -> Result<Vec<RuntimeProviderConfigRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut records: Vec<RuntimeProviderConfigRecord> =
            guard.runtime_provider_configs.values().cloned().collect();
        records.sort_by(|a, b| {
            a.org_id.as_str().cmp(b.org_id.as_str()).then_with(|| {
                runtime_kind_sort_key(a.runtime_kind).cmp(runtime_kind_sort_key(b.runtime_kind))
            })
        });
        Ok(records)
    }

    async fn list_linked_hosts(&self, org_id: &OrgId) -> Result<Vec<LinkedHostRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut out: Vec<LinkedHostRecord> = guard
            .linked_hosts
            .values()
            .filter(|h| h.org_id == *org_id && h.status == "active")
            .cloned()
            .collect();
        out.sort_by(|a, b| {
            a.created_at
                .cmp(&b.created_at)
                .then_with(|| a.id.as_str().cmp(b.id.as_str()))
        });
        Ok(out)
    }

    async fn get_linked_host(
        &self,
        org_id: &OrgId,
        host_id: &HostId,
    ) -> Result<Option<LinkedHostRecord>, OwnerError> {
        #[cfg(test)]
        self.check_failure("get_linked_host")?;
        let guard = self.inner.read().await;
        Ok(guard
            .linked_hosts
            .get(&(org_id.clone(), host_id.clone()))
            .cloned())
    }

    async fn find_linked_host_by_token_hash(
        &self,
        token_hash: &str,
    ) -> Result<Option<LinkedHostRecord>, OwnerError> {
        use subtle::ConstantTimeEq as _;
        let guard = self.inner.read().await;
        let target = token_hash.as_bytes();
        let mut matched: Option<LinkedHostRecord> = None;
        for host in guard.linked_hosts.values() {
            if let Some(ref stored) = host.token_hash {
                let stored_bytes = stored.as_bytes();
                if stored_bytes.len() == target.len() && bool::from(stored_bytes.ct_eq(target)) {
                    matched = Some(host.clone());
                }
            }
        }
        Ok(matched)
    }

    async fn create_host_pairing_token(
        &self,
        record: &HostPairingTokenRecord,
    ) -> Result<HostPairingTokenRecord, OwnerError> {
        let mut guard = self.inner.write().await;
        if !guard.organizations.contains_key(&record.org_id) {
            return Err(OwnerError::NotFound("organization not found"));
        }
        guard
            .host_pairing_tokens
            .insert(record.id.clone(), record.clone());
        Ok(record.clone())
    }

    async fn consume_host_pairing_token_and_create_host(
        &self,
        input: &ConsumeHostPairingInput,
    ) -> Result<LinkedHostRecord, OwnerError> {
        use subtle::ConstantTimeEq as _;
        if !input.installed_runtimes_json.is_object() {
            return Err(OwnerError::BadRequest(
                "installed_runtimes_json must be a JSON object",
            ));
        }
        let mut guard = self.inner.write().await;
        let target = input.pairing_token_hash.as_bytes();
        let mut matched_id: Option<String> = None;
        for (id, tok) in &guard.host_pairing_tokens {
            let stored = tok.token_hash.as_bytes();
            if stored.len() == target.len() && bool::from(stored.ct_eq(target)) {
                matched_id = Some(id.clone());
            }
        }
        let Some(token_id) = matched_id else {
            return Err(OwnerError::Unauthorized("invalid or expired pairing token"));
        };
        let tok = guard
            .host_pairing_tokens
            .get_mut(&token_id)
            .ok_or(OwnerError::Unauthorized("invalid or expired pairing token"))?;
        if tok.consumed_at.is_some() || tok.expires_at <= input.now {
            return Err(OwnerError::Unauthorized("invalid or expired pairing token"));
        }
        let org_id = tok.org_id.clone();
        let host_name = input
            .requested_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                tok.label
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })
            .or_else(|| {
                input
                    .hostname
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })
            .unwrap_or("Remote Host")
            .to_string();
        tok.consumed_at = Some(input.now);
        tok.consumed_host_id = Some(input.host_id.clone());

        let record = LinkedHostRecord {
            id: input.host_id.clone(),
            org_id,
            name: host_name,
            kind: "remote".to_string(),
            token_hash: Some(input.host_token_hash.clone()),
            status: "active".to_string(),
            hostname: input.hostname.clone(),
            os: input.os.clone(),
            arch: input.arch.clone(),
            daemon_version: input.daemon_version.clone(),
            installed_runtimes_json: input.installed_runtimes_json.clone(),
            max_concurrent_runs: None,
            last_seen_at: Some(input.now),
            created_at: input.now,
            updated_at: input.now,
        };
        guard
            .linked_hosts
            .insert((record.org_id.clone(), record.id.clone()), record.clone());
        Ok(record)
    }

    async fn update_linked_host_presence(
        &self,
        input: &UpdateLinkedHostPresenceInput,
    ) -> Result<Option<LinkedHostRecord>, OwnerError> {
        let mut guard = self.inner.write().await;
        let Some(host) = guard
            .linked_hosts
            .values_mut()
            .find(|h| h.id == input.host_id && h.kind == "remote" && h.status == "active")
        else {
            return Ok(None);
        };
        if input.hostname.is_some() {
            host.hostname = input.hostname.clone();
        }
        if input.os.is_some() {
            host.os = input.os.clone();
        }
        if input.arch.is_some() {
            host.arch = input.arch.clone();
        }
        if input.daemon_version.is_some() {
            host.daemon_version = input.daemon_version.clone();
        }
        if input.installed_runtimes_json.is_object() {
            host.installed_runtimes_json = input.installed_runtimes_json.clone();
        }
        host.last_seen_at = Some(input.last_seen_at);
        host.updated_at = input.last_seen_at;
        Ok(Some(host.clone()))
    }

    async fn update_linked_host(
        &self,
        input: &UpdateLinkedHostInput,
    ) -> Result<Option<LinkedHostRecord>, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (input.org_id.clone(), input.host_id.clone());
        if input.host_id.is_local() {
            if !guard.organizations.contains_key(&input.org_id) {
                return Ok(None);
            }
            let now = Utc::now();
            let entry = guard
                .linked_hosts
                .entry(key)
                .or_insert_with(|| LinkedHostRecord {
                    id: HostId::local(),
                    org_id: input.org_id.clone(),
                    name: "Local Host".to_string(),
                    kind: "local".to_string(),
                    token_hash: None,
                    status: "active".to_string(),
                    hostname: None,
                    os: None,
                    arch: None,
                    daemon_version: None,
                    installed_runtimes_json: serde_json::json!({}),
                    max_concurrent_runs: None,
                    last_seen_at: None,
                    created_at: now,
                    updated_at: now,
                });
            if let Some(ref name) = input.name {
                entry.name = name.trim().to_string();
            }
            if let Some(limit) = input.max_concurrent_runs {
                entry.max_concurrent_runs = limit;
            }
            entry.updated_at = now;
            return Ok(Some(entry.clone()));
        }

        let Some(host) = guard.linked_hosts.get_mut(&key) else {
            return Ok(None);
        };
        if host.kind != "remote" || host.status != "active" {
            return Ok(None);
        }
        if let Some(ref name) = input.name {
            host.name = name.trim().to_string();
        }
        if let Some(limit) = input.max_concurrent_runs {
            host.max_concurrent_runs = limit;
        }
        host.updated_at = Utc::now();
        Ok(Some(host.clone()))
    }

    async fn revoke_linked_host(
        &self,
        org_id: &OrgId,
        host_id: &HostId,
    ) -> Result<bool, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (org_id.clone(), host_id.clone());
        let Some(existing) = guard.linked_hosts.get(&key) else {
            return Ok(false);
        };
        if existing.kind != "remote" || existing.status != "active" {
            return Ok(false);
        }
        let assigned_active = guard.agents.values().any(|a| {
            a.org_id() == org_id
                && a.host_id() == Some(host_id)
                && matches!(a.status(), AgentStatus::Active | AgentStatus::Paused)
        });
        if assigned_active {
            return Err(OwnerError::Conflict(
                "cannot unlink host while active or paused agents are assigned to it; reassign or disable them first",
            ));
        }
        if let Some(host) = guard.linked_hosts.get_mut(&key) {
            host.status = "revoked".to_string();
            host.updated_at = Utc::now();
        }
        Ok(true)
    }

    async fn list_agent_harness_auth_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<AgentHarnessAuthRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut out: Vec<AgentHarnessAuthRecord> = guard
            .agent_harness_auth
            .iter()
            .filter(|((o, _), _)| o == org_id)
            .map(|(_, v)| v.clone())
            .collect();
        out.sort_by(|a, b| a.agent_id.as_str().cmp(b.agent_id.as_str()));
        Ok(out)
    }

    async fn get_agent_harness_auth(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<AgentHarnessAuthRecord>, OwnerError> {
        #[cfg(test)]
        self.check_failure("get_agent_harness_auth")?;
        let guard = self.inner.read().await;
        Ok(guard
            .agent_harness_auth
            .get(&(org_id.clone(), agent_id.clone()))
            .cloned())
    }

    async fn upsert_agent_harness_auth(
        &self,
        record: &AgentHarnessAuthRecord,
    ) -> Result<AgentHarnessAuthRecord, OwnerError> {
        if record.mode.trim().is_empty() {
            return Err(OwnerError::BadRequest(
                "harness auth mode must not be empty",
            ));
        }
        if !record.config_json.is_object() {
            return Err(OwnerError::BadRequest(
                "harness auth config_json must be a JSON object",
            ));
        }
        match (&record.encrypted_secret_blob, &record.secret_nonce) {
            (None, None) => {}
            (Some(_), Some(nonce)) if nonce.len() == 12 => {}
            _ => {
                return Err(OwnerError::BadRequest(
                    "harness auth secret ciphertext and 12-byte nonce must be paired",
                ));
            }
        }
        let mut guard = self.inner.write().await;
        let key = (record.org_id.clone(), record.agent_id.clone());
        if !guard.agents.contains_key(&key) {
            return Err(OwnerError::NotFound("agent not found in organization"));
        }
        let created_at = guard
            .agent_harness_auth
            .get(&key)
            .map(|existing| existing.created_at)
            .unwrap_or(record.created_at);
        let stored = AgentHarnessAuthRecord {
            created_at,
            ..record.clone()
        };
        guard.agent_harness_auth.insert(key, stored.clone());
        Ok(stored)
    }

    async fn delete_agent_harness_auth(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<bool, OwnerError> {
        let mut guard = self.inner.write().await;
        Ok(guard
            .agent_harness_auth
            .remove(&(org_id.clone(), agent_id.clone()))
            .is_some())
    }

    async fn list_org_runtime_model_policies(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<OrgRuntimeModelPolicyRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut out: Vec<OrgRuntimeModelPolicyRecord> = guard
            .org_runtime_model_policies
            .values()
            .filter(|rec| rec.org_id == *org_id)
            .cloned()
            .collect();
        out.sort_by_key(|rec| runtime_kind_sort_key(rec.runtime_kind));
        Ok(out)
    }

    async fn get_org_runtime_model_policy(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
    ) -> Result<Option<OrgRuntimeModelPolicyRecord>, OwnerError> {
        let guard = self.inner.read().await;
        if guard.fail_org_runtime_model_policy_reads {
            return Err(OwnerError::Internal);
        }
        Ok(guard
            .org_runtime_model_policies
            .get(&(org_id.clone(), runtime_kind))
            .cloned())
    }

    async fn upsert_org_runtime_model_policy(
        &self,
        record: &OrgRuntimeModelPolicyRecord,
    ) -> Result<OrgRuntimeModelPolicyRecord, OwnerError> {
        let mut guard = self.inner.write().await;
        if !guard.organizations.contains_key(&record.org_id) {
            return Err(OwnerError::NotFound("organization not found"));
        }
        guard
            .org_runtime_model_policies
            .insert((record.org_id.clone(), record.runtime_kind), record.clone());
        Ok(record.clone())
    }

    async fn list_comms_rooms_for_org(
        &self,
        org_id: &OrgId,
        status: Option<CommsRoomStatus>,
        limit: usize,
    ) -> Result<Vec<CommsRoomRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut rooms: Vec<CommsRoomRecord> = guard
            .comms_rooms
            .values()
            .filter(|r| r.org_id == *org_id && status.is_none_or(|s| r.status == s))
            .cloned()
            .collect();
        rooms.sort_by(|a, b| {
            b.updated_at
                .cmp(&a.updated_at)
                .then_with(|| a.id.cmp(&b.id))
        });
        rooms.truncate(limit);
        Ok(rooms)
    }

    async fn get_comms_room(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<Option<CommsRoomRecord>, OwnerError> {
        #[cfg(test)]
        self.check_failure("get_comms_room")?;
        let guard = self.inner.read().await;
        Ok(guard
            .comms_rooms
            .get(&(org_id.clone(), room_id.clone()))
            .cloned())
    }

    async fn create_comms_room(
        &self,
        input: &NewCommsRoomInput,
    ) -> Result<(CommsRoomRecord, Vec<CommsParticipantRecord>), OwnerError> {
        let mut guard = self.inner.write().await;
        if !guard.organizations.contains_key(&input.room.org_id) {
            return Err(OwnerError::NotFound("organization not found"));
        }
        let key = (input.room.org_id.clone(), input.room.id.clone());
        if guard.comms_rooms.contains_key(&key) {
            return Err(OwnerError::Conflict("comms room already exists"));
        }
        if let Some(ref creator_id) = input.room.created_by_agent_id {
            if !guard
                .agents
                .contains_key(&(input.room.org_id.clone(), creator_id.clone()))
            {
                return Err(OwnerError::NotFound(
                    "creator agent not found in organization",
                ));
            }
            let active_count = guard
                .comms_rooms
                .values()
                .filter(|r| {
                    r.org_id == input.room.org_id
                        && !r.status.is_closed()
                        && r.created_by_agent_id.as_ref() == Some(creator_id)
                })
                .count();
            if active_count >= MAX_ACTIVE_COMMS_ROOMS_PER_AGENT {
                return Err(OwnerError::Conflict(
                    "agent has reached the maximum number of active communication rooms",
                ));
            }
        }
        if let Some(ref sid) = input.room.parent_chat_session_id
            && !guard
                .chat_sessions
                .contains_key(&(input.room.org_id.clone(), sid.clone()))
        {
            return Err(OwnerError::NotFound(
                "parent chat session not found in organization",
            ));
        }
        if let Some(ref pid) = input.room.product_id
            && !guard
                .products
                .contains_key(&(input.room.org_id.clone(), pid.clone()))
        {
            return Err(OwnerError::NotFound("product not found in organization"));
        }
        if let Some(ref prid) = input.room.project_id
            && !guard
                .projects
                .contains_key(&(input.room.org_id.clone(), prid.clone()))
        {
            return Err(OwnerError::NotFound("project not found in organization"));
        }
        if let Some(ref tid) = input.room.ticket_id
            && !guard
                .tickets
                .contains_key(&(input.room.org_id.clone(), tid.clone()))
        {
            return Err(OwnerError::NotFound("ticket not found in organization"));
        }
        if let Some(ref cid) = input.room.escalation_card_id
            && !guard
                .decision_cards
                .contains_key(&(input.room.org_id.clone(), cid.clone()))
        {
            return Err(OwnerError::NotFound(
                "escalation decision card not found in organization",
            ));
        }
        for p in &input.participants {
            if !guard
                .agents
                .contains_key(&(p.org_id.clone(), p.agent_id.clone()))
            {
                return Err(OwnerError::NotFound(
                    "participant agent not found in organization",
                ));
            }
        }
        guard.comms_rooms.insert(key.clone(), input.room.clone());
        guard
            .comms_participants
            .insert(key.clone(), input.participants.clone());
        guard.comms_messages.insert(key.clone(), Vec::new());
        guard.comms_turns.insert(key.clone(), Vec::new());
        guard.comms_events.insert(key, Vec::new());
        Ok((input.room.clone(), input.participants.clone()))
    }

    async fn list_comms_participants(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<Vec<CommsParticipantRecord>, OwnerError> {
        #[cfg(test)]
        self.check_failure("list_comms_participants")?;
        let guard = self.inner.read().await;
        let mut list = guard
            .comms_participants
            .get(&(org_id.clone(), room_id.clone()))
            .cloned()
            .unwrap_or_default();
        list.sort_by(|a, b| {
            a.joined_at
                .cmp(&b.joined_at)
                .then_with(|| a.agent_id.cmp(&b.agent_id))
        });
        Ok(list)
    }

    async fn list_comms_participants_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<CommsParticipantRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut out = Vec::new();
        for ((p_org, _), list) in &guard.comms_participants {
            if p_org == org_id {
                out.extend(list.iter().cloned());
            }
        }
        out.sort_by(|a, b| {
            a.joined_at
                .cmp(&b.joined_at)
                .then_with(|| a.agent_id.cmp(&b.agent_id))
        });
        Ok(out)
    }

    async fn add_comms_participant(
        &self,
        participant: &CommsParticipantRecord,
        upgrade_to_cross_team: bool,
    ) -> Result<CommsParticipantRecord, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (participant.org_id.clone(), participant.room_id.clone());
        if !guard
            .agents
            .contains_key(&(participant.org_id.clone(), participant.agent_id.clone()))
        {
            return Err(OwnerError::NotFound("agent not found in organization"));
        }
        let Some(room_status) = guard.comms_rooms.get(&key).map(|r| r.status) else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        if room_status.is_closed() {
            return Err(OwnerError::Conflict(
                "cannot invite participants to a closed room",
            ));
        }
        // Check duplicate membership BEFORE mutating `room.kind` or `room.updated_at`.
        if guard
            .comms_participants
            .get(&key)
            .is_some_and(|list| list.iter().any(|p| p.agent_id == participant.agent_id))
        {
            return Err(OwnerError::Conflict(
                "agent is already a participant in this room",
            ));
        }

        let now = Utc::now();
        if let Some(room) = guard.comms_rooms.get_mut(&key) {
            if upgrade_to_cross_team {
                room.kind = CommsRoomKind::CrossTeam;
            }
            room.updated_at = advance_timestamp(room.updated_at, now);
        }

        guard
            .comms_participants
            .entry(key)
            .or_default()
            .push(participant.clone());
        Ok(participant.clone())
    }

    async fn list_comms_messages(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<Vec<CommsMessageRecord>, OwnerError> {
        #[cfg(test)]
        self.check_failure("list_comms_messages")?;
        let guard = self.inner.read().await;
        Ok(guard
            .comms_messages
            .get(&(org_id.clone(), room_id.clone()))
            .cloned()
            .unwrap_or_default())
    }

    async fn list_latest_comms_messages_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<HashMap<RoomId, (CommsMessageRecord, u64)>, OwnerError> {
        let guard = self.inner.read().await;
        let mut out = HashMap::new();
        for ((m_org, room_id), list) in &guard.comms_messages {
            if m_org == org_id
                && let Some(last) = list.last()
            {
                out.insert(room_id.clone(), (last.clone(), list.len() as u64));
            }
        }
        Ok(out)
    }

    async fn append_comms_message(
        &self,
        input: &AppendCommsMessageInput,
    ) -> Result<(CommsRoomRecord, CommsMessageRecord), OwnerError> {
        let res = self
            .append_comms_message_and_enqueue_turns(input, &[])
            .await?;
        Ok((res.room, res.message))
    }

    async fn append_comms_message_and_enqueue_turns_checked(
        &self,
        input: &AppendCommsMessageInput,
        turns: &[EnqueueCommsTurnInput],
        claim: Option<&CommsTurnRecord>,
    ) -> Result<AppendCommsMessageResult, OwnerError> {
        #[cfg(test)]
        self.check_failure("append_comms_message_and_enqueue_turns_checked")?;
        let mut guard = self.inner.write().await;
        let key = (input.org_id.clone(), input.room_id.clone());
        let now = Utc::now();

        if !guard.comms_rooms.contains_key(&key) {
            return Err(OwnerError::NotFound("comms room not found"));
        }
        if input.sender_kind == CommsMessageSenderKind::Agent
            && let Some(ref sender_id) = input.sender_agent_id
        {
            let is_member = guard
                .comms_participants
                .get(&key)
                .is_some_and(|list| list.iter().any(|p| &p.agent_id == sender_id));
            if !is_member {
                return Err(OwnerError::Forbidden(
                    "agent is not a participant in this room",
                ));
            }
        }

        if let Some(existing_msg) = guard
            .comms_messages
            .get(&key)
            .and_then(|msgs| msgs.iter().find(|m| m.id == input.id))
            .cloned()
        {
            let room_snapshot = guard.comms_rooms.get(&key).unwrap().clone();
            return Ok(AppendCommsMessageResult {
                room: room_snapshot,
                message: existing_msg,
                enqueued_turns: Vec::new(),
                resumed_from_owner_input: false,
                already_existed: true,
                persisted_events: Vec::new(),
            });
        }

        if let Some(claim) = claim
            && (input.turn_id.as_ref() != Some(&claim.id)
                || !guard.comms_turns.get(&key).is_some_and(|turns| {
                    turns.iter().any(|t| {
                        t.id == claim.id
                            && t.status == CommsTurnStatus::Running
                            && t.started_at == claim.started_at
                            && t.leased_until.is_some_and(|until| until > now)
                    })
                }))
        {
            return Err(OwnerError::Conflict("comms turn lease lost"));
        }

        let next_seq = guard
            .comms_messages
            .get(&key)
            .and_then(|v| v.last().map(|m| m.seq + 1))
            .unwrap_or(1);

        let has_pending_room_questions =
            if input.resume_from_owner_input && input.require_no_escalation_card {
                guard.agent_questions.values().any(|q| {
                    q.org_id == input.org_id
                        && q.comms_room_id.as_ref() == Some(&input.room_id)
                        && q.status == AgentQuestionStatus::Pending
                })
            } else {
                false
            };

        let mut resumed_from_owner_input = false;
        let room_snapshot = {
            let room = guard.comms_rooms.get_mut(&key).unwrap();
            if room.status.is_closed() {
                return Err(OwnerError::Conflict(COMMS_ERR_ROOM_CLOSED));
            }
            if room.status == CommsRoomStatus::NeedsOwnerInput && input.resume_from_owner_input {
                if input.require_no_escalation_card {
                    if room.escalation_card_id.is_some() || has_pending_room_questions {
                        return Err(OwnerError::Conflict(COMMS_ERR_ESCALATION_CARD_MISMATCH));
                    }
                } else if let Some(ref expected_card_id) = input.expected_escalation_card_id
                    && room.escalation_card_id.as_ref() != Some(expected_card_id)
                {
                    return Err(OwnerError::Conflict(COMMS_ERR_ESCALATION_CARD_MISMATCH));
                }
                room.turn_limit = extend_turn_limit_if_exhausted(
                    room.turn_count,
                    room.turn_limit,
                    COMMS_ROOM_CONTINUE_TURN_INCREMENT,
                )?;
                room.status = CommsRoomStatus::Active;
                room.pause_reason = None;
                room.escalation_card_id = None;
                resumed_from_owner_input = true;
            } else if room.status == CommsRoomStatus::Paused
                && input.resume_from_owner_input
                && !input.require_no_escalation_card
                && let Some(ref expected_card_id) = input.expected_escalation_card_id
            {
                match room.escalation_card_id.as_ref() {
                    Some(current_card_id) if current_card_id == expected_card_id => {
                        room.turn_limit = extend_turn_limit_if_exhausted(
                            room.turn_count,
                            room.turn_limit,
                            COMMS_ROOM_CONTINUE_TURN_INCREMENT,
                        )?;
                        room.status = CommsRoomStatus::Active;
                        room.pause_reason = None;
                        room.escalation_card_id = None;
                        resumed_from_owner_input = true;
                    }
                    Some(_) => {
                        return Err(OwnerError::Conflict(COMMS_ERR_ESCALATION_CARD_MISMATCH));
                    }
                    None => {
                        return Err(OwnerError::Conflict(COMMS_ERR_ROOM_NOT_ACTIVE));
                    }
                }
            } else if input.allow_non_active_for_close {
                // Closing summary allowed on active, paused, or needs_owner_input rooms.
            } else if room.status != CommsRoomStatus::Active {
                return Err(OwnerError::Conflict(COMMS_ERR_ROOM_NOT_ACTIVE));
            }
            room.updated_at = advance_timestamp(room.updated_at, now);
            room.clone()
        };

        let msg = CommsMessageRecord {
            id: input.id.clone(),
            org_id: input.org_id.clone(),
            room_id: input.room_id.clone(),
            seq: next_seq,
            sender_kind: input.sender_kind,
            sender_agent_id: input.sender_agent_id.clone(),
            turn_id: input.turn_id.clone(),
            content: input.content.clone(),
            mentioned_agent_ids: input.mentioned_agent_ids.clone(),
            model: input.model.clone(),
            tool_summary_json: input.tool_summary_json.clone(),
            created_at: now,
        };
        guard
            .comms_messages
            .entry(key.clone())
            .or_default()
            .push(msg.clone());

        let mut created_turns = Vec::with_capacity(turns.len());
        let room_turns = guard.comms_turns.entry(key.clone()).or_default();
        for t in turns {
            // Deduplicate queued turns per (room_id, target_agent_id) so repeated mentions do not
            // double-enqueue or double-charge turn_limit while a turn is already queued.
            // If the agent only has a Running turn (and no Queued turn), 1 follow-up IS queued.
            let already_queued = room_turns.iter().any(|existing| {
                existing.status == CommsTurnStatus::Queued
                    && existing.target_agent_id == t.target_agent_id
            });
            if already_queued {
                continue;
            }
            let rec = CommsTurnRecord {
                id: t.id.clone(),
                org_id: t.org_id.clone(),
                room_id: t.room_id.clone(),
                target_agent_id: t.target_agent_id.clone(),
                triggered_by_message_id: t.triggered_by_message_id.clone(),
                status: CommsTurnStatus::Queued,
                error_message: None,
                created_at: now,
                started_at: None,
                completed_at: None,
                leased_until: None,
            };
            room_turns.push(rec.clone());
            created_turns.push(rec);
        }

        let materialized = super::backend::materialize_comms_delivery_events(
            &input.delivery_events,
            &room_snapshot,
            &msg,
            resumed_from_owner_input,
        );
        let mut persisted_events = Vec::with_capacity(materialized.len());
        if !materialized.is_empty() {
            let room_events = guard.comms_events.entry(key).or_default();
            let start_seq = room_events.last().map(|e| e.seq + 1).unwrap_or(1);
            for (next_event_seq, (turn_id, event_type, payload_json)) in
                (start_seq..).zip(materialized)
            {
                let ev = CommsEventRecord {
                    org_id: input.org_id.clone(),
                    room_id: input.room_id.clone(),
                    seq: next_event_seq,
                    turn_id,
                    event_type,
                    payload_json,
                    created_at: now,
                };
                room_events.push(ev.clone());
                persisted_events.push(ev);
            }
        }

        Ok(AppendCommsMessageResult {
            room: room_snapshot,
            message: msg,
            enqueued_turns: created_turns,
            resumed_from_owner_input,
            already_existed: false,
            persisted_events,
        })
    }

    async fn enqueue_comms_turns(
        &self,
        turns: &[EnqueueCommsTurnInput],
    ) -> Result<Vec<CommsTurnRecord>, OwnerError> {
        if turns.is_empty() {
            return Ok(Vec::new());
        }
        let mut guard = self.inner.write().await;
        let now = Utc::now();
        for t in turns {
            let key = (t.org_id.clone(), t.room_id.clone());
            let Some(room) = guard.comms_rooms.get(&key) else {
                return Err(OwnerError::NotFound("comms room not found"));
            };
            if room.status.is_closed() {
                return Err(OwnerError::Conflict("comms room is closed"));
            }
        }
        let mut created = Vec::with_capacity(turns.len());
        for t in turns {
            let key = (t.org_id.clone(), t.room_id.clone());
            let rec = CommsTurnRecord {
                id: t.id.clone(),
                org_id: t.org_id.clone(),
                room_id: t.room_id.clone(),
                target_agent_id: t.target_agent_id.clone(),
                triggered_by_message_id: t.triggered_by_message_id.clone(),
                status: CommsTurnStatus::Queued,
                error_message: None,
                created_at: now,
                started_at: None,
                completed_at: None,
                leased_until: None,
            };
            guard.comms_turns.entry(key).or_default().push(rec.clone());
            created.push(rec);
        }
        Ok(created)
    }

    async fn list_comms_turns(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<Vec<CommsTurnRecord>, OwnerError> {
        let guard = self.inner.read().await;
        Ok(guard
            .comms_turns
            .get(&(org_id.clone(), room_id.clone()))
            .cloned()
            .unwrap_or_default())
    }

    async fn list_active_comms_turns(&self) -> Result<Vec<CommsTurnRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut out = Vec::new();
        for list in guard.comms_turns.values() {
            for t in list {
                if t.status.is_active() {
                    out.push(t.clone());
                }
            }
        }
        out.sort_by(|a, b| {
            a.created_at
                .cmp(&b.created_at)
                .then_with(|| a.id.cmp(&b.id))
        });
        Ok(out)
    }

    async fn list_active_comms_turns_with_context_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ActiveCommsTurnContext>, OwnerError> {
        let guard = self.inner.read().await;
        let mut out = Vec::new();
        for ((key_org_id, room_id), list) in &guard.comms_turns {
            if key_org_id != org_id {
                continue;
            }
            let Some(room) = guard.comms_rooms.get(&(org_id.clone(), room_id.clone())) else {
                continue;
            };
            let room_is_active = room.status == CommsRoomStatus::Active;
            for turn in list {
                let is_live = turn.status == CommsTurnStatus::Running
                    || (turn.status == CommsTurnStatus::Queued && room_is_active);
                if turn.org_id != *org_id || !is_live {
                    continue;
                }
                out.push(ActiveCommsTurnContext {
                    turn: turn.clone(),
                    room_title: room.title.clone(),
                    project_id: room.project_id.clone(),
                    ticket_id: room.ticket_id.clone(),
                });
            }
        }
        out.sort_by(|a, b| {
            a.turn
                .created_at
                .cmp(&b.turn.created_at)
                .then_with(|| a.turn.id.cmp(&b.turn.id))
        });
        Ok(out)
    }

    async fn claim_next_queued_comms_turn_with_lease(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        lease: Option<ChronoDuration>,
    ) -> Result<ClaimNextCommsTurnResult, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (org_id.clone(), room_id.clone());
        let Some(room_status) = guard.comms_rooms.get(&key).map(|r| r.status) else {
            return Ok(ClaimNextCommsTurnResult::NotActive);
        };
        if room_status != CommsRoomStatus::Active {
            return Ok(ClaimNextCommsTurnResult::NotActive);
        }

        let has_running = guard
            .comms_turns
            .get(&key)
            .is_some_and(|list| list.iter().any(|t| t.status == CommsTurnStatus::Running));
        if has_running {
            return Ok(ClaimNextCommsTurnResult::Empty);
        }

        let now = Utc::now();
        let participant_ids: HashSet<AgentId> = guard
            .comms_participants
            .get(&key)
            .map(|list| list.iter().map(|p| p.agent_id.clone()).collect())
            .unwrap_or_default();

        // Cancel any queued turns whose target agent is no longer a participant in the room.
        let mut next_idx: Option<usize> = None;
        let mut cancelled_any = false;
        if let Some(turns) = guard.comms_turns.get_mut(&key) {
            for (idx, t) in turns.iter_mut().enumerate() {
                if t.status != CommsTurnStatus::Queued {
                    continue;
                }
                if !participant_ids.contains(&t.target_agent_id) {
                    t.status = CommsTurnStatus::Cancelled;
                    t.error_message =
                        Some("Target agent is no longer a participant in this room".to_string());
                    t.completed_at = Some(now);
                    cancelled_any = true;
                    continue;
                }
                next_idx = Some(idx);
                break;
            }
        }
        if cancelled_any && let Some(room) = guard.comms_rooms.get_mut(&key) {
            room.updated_at = advance_timestamp(room.updated_at, now);
        }
        let Some(idx) = next_idx else {
            return Ok(ClaimNextCommsTurnResult::Empty);
        };

        let (over_limit, room_snapshot) = {
            let room = guard.comms_rooms.get_mut(&key).unwrap();
            if room.turn_count >= room.turn_limit {
                room.status = CommsRoomStatus::Paused;
                room.pause_reason = Some(format!(
                    "Turn limit reached ({} turns). Continue (+{} turns) or Close.",
                    room.turn_limit, COMMS_ROOM_CONTINUE_TURN_INCREMENT
                ));
                room.updated_at = advance_timestamp(room.updated_at, now);
                (true, room.clone())
            } else {
                room.turn_count += 1;
                room.updated_at = advance_timestamp(room.updated_at, now);
                (false, room.clone())
            }
        };

        if over_limit {
            return Ok(ClaimNextCommsTurnResult::TurnLimitReached {
                room: room_snapshot,
            });
        }

        let turn = &mut guard.comms_turns.get_mut(&key).unwrap()[idx];
        turn.status = CommsTurnStatus::Running;
        turn.started_at = Some(now);
        turn.leased_until = lease.map(|duration| now + duration);
        Ok(ClaimNextCommsTurnResult::Claimed {
            room: room_snapshot,
            turn: turn.clone(),
        })
    }

    async fn requeue_claimed_comms_turn(
        &self,
        claim: &CommsTurnRecord,
    ) -> Result<bool, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (claim.org_id.clone(), claim.room_id.clone());
        let Some(room) = guard.comms_rooms.get(&key) else {
            return Ok(false);
        };
        if room.status != CommsRoomStatus::Active {
            return Ok(false);
        }
        let Some(turn) = guard
            .comms_turns
            .get_mut(&key)
            .and_then(|turns| turns.iter_mut().find(|t| t.id == claim.id))
            .filter(|t| {
                t.status == CommsTurnStatus::Running
                    && t.started_at == claim.started_at
                    && t.leased_until.is_some()
            })
        else {
            return Ok(false);
        };
        turn.status = CommsTurnStatus::Queued;
        turn.started_at = None;
        turn.leased_until = None;
        let room = guard.comms_rooms.get_mut(&key).unwrap();
        room.turn_count -= 1;
        room.updated_at = advance_timestamp(room.updated_at, Utc::now());
        Ok(true)
    }

    async fn transition_comms_turn(
        &self,
        input: &CompleteCommsTurnInput,
        only_if_orphaned: bool,
    ) -> Result<Option<(CommsTurnRecord, bool)>, OwnerError> {
        #[cfg(test)]
        self.check_failure("transition_comms_turn")?;
        let mut guard = self.inner.write().await;
        let key = (input.org_id.clone(), input.room_id.clone());
        let now = Utc::now();
        let (transitioned, updated_turn) = {
            let Some(list) = guard.comms_turns.get_mut(&key) else {
                return Ok(None);
            };
            let Some(turn) = list.iter_mut().find(|t| t.id == input.turn_id) else {
                return Ok(None);
            };
            if turn.status.is_terminal()
                || (only_if_orphaned
                    && (turn.status != CommsTurnStatus::Running
                        || turn.leased_until.is_some_and(|until| until > now)))
            {
                (false, turn.clone())
            } else {
                turn.status = input.status;
                turn.error_message = input.error_message.clone();
                turn.completed_at = Some(now);
                (true, turn.clone())
            }
        };
        if transitioned && let Some(room) = guard.comms_rooms.get_mut(&key) {
            room.updated_at = advance_timestamp(room.updated_at, now);
        }
        Ok(Some((updated_turn, transitioned)))
    }

    async fn renew_comms_turn_lease(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: &RoomTurnId,
        lease: ChronoDuration,
    ) -> Result<bool, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (org_id.clone(), room_id.clone());
        let Some(room) = guard.comms_rooms.get(&key) else {
            return Ok(false);
        };
        if room.status != CommsRoomStatus::Active {
            return Ok(false);
        }
        let Some(list) = guard.comms_turns.get_mut(&key) else {
            return Ok(false);
        };
        let Some(turn) = list.iter_mut().find(|t| t.id == *turn_id) else {
            return Ok(false);
        };
        if turn.status != CommsTurnStatus::Running
            || turn.leased_until.is_some_and(|until| until <= Utc::now())
        {
            return Ok(false);
        }
        let leased_until = Utc::now() + lease;
        turn.leased_until = Some(match turn.leased_until {
            Some(existing) if existing > leased_until => existing,
            _ => leased_until,
        });
        Ok(true)
    }

    async fn fail_stale_running_comms_turn_if_expired(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: &RoomTurnId,
        now: DateTime<Utc>,
        default_timeout_grace: ChronoDuration,
        error_message: &str,
    ) -> Result<bool, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (org_id.clone(), room_id.clone());
        let transitioned = {
            let Some(list) = guard.comms_turns.get_mut(&key) else {
                return Ok(false);
            };
            let Some(turn) = list.iter_mut().find(|t| t.id == *turn_id) else {
                return Ok(false);
            };
            if turn.status != CommsTurnStatus::Running {
                return Ok(false);
            }
            let started = turn.started_at.unwrap_or(turn.created_at);
            let base_deadline = started + default_timeout_grace;
            let effective_deadline = match turn.leased_until {
                Some(lu) if lu > base_deadline => lu,
                _ => base_deadline,
            };
            if effective_deadline > now {
                return Ok(false);
            }
            turn.status = CommsTurnStatus::Failed;
            turn.error_message = Some(error_message.to_string());
            turn.completed_at = Some(now);
            true
        };
        if transitioned && let Some(room) = guard.comms_rooms.get_mut(&key) {
            room.updated_at = advance_timestamp(room.updated_at, now);
        }
        Ok(transitioned)
    }

    async fn pause_comms_room(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        status: CommsRoomStatus,
        pause_reason: &str,
        escalation_card_id: Option<&DecisionCardId>,
    ) -> Result<Option<CommsRoomRecord>, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (org_id.clone(), room_id.clone());
        let Some(room) = guard.comms_rooms.get_mut(&key) else {
            return Ok(None);
        };
        if room.status.is_closed() {
            return Err(OwnerError::Conflict("closed room cannot be paused"));
        }
        let now = Utc::now();
        room.status = status;
        room.pause_reason = Some(pause_reason.to_string());
        if let Some(cid) = escalation_card_id {
            room.escalation_card_id = Some(cid.clone());
        }
        room.updated_at = advance_timestamp(room.updated_at, now);
        Ok(Some(room.clone()))
    }

    async fn escalate_comms_room(
        &self,
        input: &EscalateCommsRoomInput,
    ) -> Result<EscalateCommsRoomResult, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (input.org_id.clone(), input.room_id.clone());
        let Some(room_status) = guard.comms_rooms.get(&key).map(|r| r.status) else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        match room_status {
            CommsRoomStatus::Closed => {
                return Err(OwnerError::Conflict("cannot escalate a closed room"));
            }
            CommsRoomStatus::Paused => {
                return Err(OwnerError::Conflict("cannot escalate a paused room"));
            }
            CommsRoomStatus::NeedsOwnerInput => {
                let existing = guard.comms_rooms.get(&key).unwrap().clone();
                let card_id = existing.escalation_card_id.clone();
                return Ok(EscalateCommsRoomResult {
                    room: existing,
                    escalation_card_id: card_id,
                    already_escalated: true,
                });
            }
            CommsRoomStatus::Active => {}
        }

        let now = Utc::now();
        let mut created_card_id = None;
        if let Some(ref card) = input.decision_card {
            let Some(product_record) = guard
                .products
                .get(&(card.org_id().clone(), card.product_id().clone()))
            else {
                return Err(OwnerError::NotFound("product not found in organization"));
            };
            if product_record.product.status().is_archived() {
                return Err(OwnerError::Conflict(
                    "cannot create decision cards under an archived product",
                ));
            }
            let card_key = (card.org_id().clone(), card.id().clone());
            if guard.decision_cards.contains_key(&card_key) {
                return Err(OwnerError::Conflict(
                    "decision card identifier already exists",
                ));
            }
            guard.decision_cards.insert(
                card_key,
                DecisionCardRecord {
                    card: card.clone(),
                    inbox_metadata: input.inbox_metadata.clone(),
                    created_at: now,
                    resolved_at: None,
                },
            );
            created_card_id = Some(card.id().clone());
        }

        let room_snapshot = {
            let room = guard.comms_rooms.get_mut(&key).unwrap();
            room.status = CommsRoomStatus::NeedsOwnerInput;
            room.pause_reason = Some(input.pause_reason.clone());
            if let Some(ref cid) = created_card_id {
                room.escalation_card_id = Some(cid.clone());
            }
            room.updated_at = advance_timestamp(room.updated_at, now);
            room.clone()
        };
        if let Some(turns) = guard.comms_turns.get_mut(&key) {
            for t in turns.iter_mut() {
                if t.status == CommsTurnStatus::Queued {
                    t.status = CommsTurnStatus::Cancelled;
                    t.error_message = Some("Cancelled because room escalated to owner".to_string());
                    t.completed_at = Some(now);
                }
            }
        }
        Ok(EscalateCommsRoomResult {
            escalation_card_id: room_snapshot.escalation_card_id.clone(),
            room: room_snapshot,
            already_escalated: false,
        })
    }

    async fn revert_comms_room_direct_escalation(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<bool, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (org_id.clone(), room_id.clone());
        let Some(room) = guard.comms_rooms.get_mut(&key) else {
            return Ok(false);
        };
        if room.status != CommsRoomStatus::NeedsOwnerInput || room.escalation_card_id.is_some() {
            return Ok(false);
        }
        let now = Utc::now();
        room.status = CommsRoomStatus::Active;
        room.pause_reason = None;
        room.updated_at = advance_timestamp(room.updated_at, now);
        Ok(true)
    }

    async fn continue_comms_room(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        extend_by: i32,
    ) -> Result<Option<CommsRoomRecord>, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (org_id.clone(), room_id.clone());
        let Some(room) = guard.comms_rooms.get_mut(&key) else {
            return Ok(None);
        };
        if room.status.is_closed() {
            return Err(OwnerError::Conflict("closed room cannot be continued"));
        }
        room.turn_limit =
            extend_turn_limit_if_exhausted(room.turn_count, room.turn_limit, extend_by)?;
        let now = Utc::now();
        room.status = CommsRoomStatus::Active;
        room.pause_reason = None;
        room.escalation_card_id = None;
        room.updated_at = advance_timestamp(room.updated_at, now);
        Ok(Some(room.clone()))
    }

    async fn close_comms_room(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<Option<CloseCommsRoomResult>, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (org_id.clone(), room_id.clone());
        let now = Utc::now();
        let (room_snapshot, transitioned_to_closed, prev_escalation_card_id) = {
            let Some(room) = guard.comms_rooms.get_mut(&key) else {
                return Ok(None);
            };
            let transitioned = !room.status.is_closed();
            let prev_card_id = room.escalation_card_id.take();
            room.status = CommsRoomStatus::Closed;
            room.pause_reason = None;
            room.updated_at = advance_timestamp(room.updated_at, now);
            if room.closed_at.is_none() {
                room.closed_at = Some(now);
            }
            (room.clone(), transitioned, prev_card_id)
        };
        let mut cancelled = 0u64;
        if let Some(turns) = guard.comms_turns.get_mut(&key) {
            for t in turns.iter_mut() {
                if t.status == CommsTurnStatus::Queued {
                    t.status = CommsTurnStatus::Cancelled;
                    t.error_message = Some("Room closed".to_string());
                    t.completed_at = Some(now);
                    cancelled += 1;
                }
            }
        }
        let mut dismissed_questions = Vec::new();
        for q in guard.agent_questions.values_mut() {
            if &q.org_id == org_id
                && q.comms_room_id.as_ref() == Some(room_id)
                && q.status == AgentQuestionStatus::Pending
            {
                q.status = AgentQuestionStatus::Dismissed;
                q.answered_at = Some(now);
                q.updated_at = advance_timestamp(q.updated_at, now);
                dismissed_questions.push(q.clone());
            }
        }
        dismissed_questions.sort_by(|a, b| {
            a.created_at
                .cmp(&b.created_at)
                .then_with(|| a.id.cmp(&b.id))
        });

        let mut linked_card_ids: BTreeSet<DecisionCardId> = BTreeSet::new();
        if let Some(card_id) = prev_escalation_card_id {
            linked_card_ids.insert(card_id);
        }
        for q in &dismissed_questions {
            if let Some(ref card_id) = q.escalation_card_id {
                linked_card_ids.insert(card_id.clone());
            }
        }
        for card_id in linked_card_ids {
            if let Some(rec) = guard.decision_cards.get_mut(&(org_id.clone(), card_id))
                && rec.card.is_pending()
            {
                let actor = DecisionActor::operator("system").map_err(|_| OwnerError::Internal)?;
                if rec.card.supersede("Room closed", actor).is_ok() {
                    rec.resolved_at = Some(now);
                    if let Some(obj) = rec.inbox_metadata.as_object_mut() {
                        obj.insert("resolution_note".to_string(), json!("Room closed"));
                    }
                }
            }
        }
        Ok(Some(CloseCommsRoomResult {
            room: room_snapshot,
            cancelled_queued_turns: cancelled,
            transitioned_to_closed,
            dismissed_questions,
        }))
    }

    async fn append_comms_event(
        &self,
        input: &AppendCommsEventInput,
    ) -> Result<CommsEventRecord, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (input.org_id.clone(), input.room_id.clone());
        if !guard.comms_rooms.contains_key(&key) {
            return Err(OwnerError::NotFound("comms room not found"));
        }
        let next_seq = guard
            .comms_events
            .get(&key)
            .and_then(|v| v.last().map(|e| e.seq + 1))
            .unwrap_or(1);
        let rec = CommsEventRecord {
            org_id: input.org_id.clone(),
            room_id: input.room_id.clone(),
            seq: next_seq,
            turn_id: input.turn_id.clone(),
            event_type: input.event_type.clone(),
            payload_json: input.payload_json.clone(),
            created_at: Utc::now(),
        };
        guard.comms_events.entry(key).or_default().push(rec.clone());
        Ok(rec)
    }

    async fn list_comms_events(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        since_seq: i64,
    ) -> Result<Vec<CommsEventRecord>, OwnerError> {
        let guard = self.inner.read().await;
        Ok(guard
            .comms_events
            .get(&(org_id.clone(), room_id.clone()))
            .map(|list| list.iter().filter(|e| e.seq > since_seq).cloned().collect())
            .unwrap_or_default())
    }

    async fn list_comms_events_filtered(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        since_seq: i64,
        exclude_historical_deltas: bool,
        limit: usize,
    ) -> Result<Vec<CommsEventRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let key = (org_id.clone(), room_id.clone());
        let Some(list) = guard.comms_events.get(&key) else {
            return Ok(Vec::new());
        };
        if !exclude_historical_deltas {
            if limit == 0 {
                return Ok(Vec::new());
            }
            let mut events: Vec<CommsEventRecord> =
                list.iter().filter(|e| e.seq > since_seq).cloned().collect();
            events.sort_by_key(|e| e.seq);
            if events.len() > limit {
                let drain_count = events.len() - limit;
                events.drain(..drain_count);
            }
            return Ok(events);
        }

        let active_turn_ids: HashSet<&RoomTurnId> = guard
            .comms_turns
            .get(&key)
            .map(|turns| {
                turns
                    .iter()
                    .filter(|t| t.status.is_active())
                    .map(|t| &t.id)
                    .collect()
            })
            .unwrap_or_default();

        let mut non_delta_events: Vec<CommsEventRecord> = Vec::new();
        let mut active_delta_events: Vec<CommsEventRecord> = Vec::new();
        for ev in list.iter().filter(|e| e.seq > since_seq) {
            if ev.event_type == "delta_text" {
                if ev
                    .turn_id
                    .as_ref()
                    .is_some_and(|tid| active_turn_ids.contains(tid))
                {
                    active_delta_events.push(ev.clone());
                }
            } else {
                non_delta_events.push(ev.clone());
            }
        }
        non_delta_events.sort_by_key(|e| e.seq);
        if non_delta_events.len() > limit {
            let drain_count = non_delta_events.len() - limit;
            non_delta_events.drain(..drain_count);
        }
        non_delta_events.extend(active_delta_events);
        non_delta_events.sort_by_key(|e| e.seq);
        Ok(non_delta_events)
    }

    async fn list_comms_turn_events_by_type(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: &RoomTurnId,
        event_type: &str,
    ) -> Result<Vec<CommsEventRecord>, OwnerError> {
        let guard = self.inner.read().await;
        let mut events: Vec<CommsEventRecord> = guard
            .comms_events
            .get(&(org_id.clone(), room_id.clone()))
            .map(|list| {
                list.iter()
                    .filter(|ev| {
                        ev.turn_id.as_ref() == Some(turn_id) && ev.event_type == event_type
                    })
                    .cloned()
                    .collect()
            })
            .unwrap_or_default();
        events.sort_by_key(|e| e.seq);
        Ok(events)
    }

    async fn get_latest_comms_approval_resolved_event(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        card_id: &DecisionCardId,
    ) -> Result<Option<CommsEventRecord>, OwnerError> {
        let guard = self.inner.read().await;
        Ok(guard
            .comms_events
            .get(&(org_id.clone(), room_id.clone()))
            .and_then(|list| {
                list.iter()
                    .rev()
                    .find(|ev| {
                        ev.event_type == "approval_resolved"
                            && ev
                                .payload_json
                                .get("decision_card_id")
                                .and_then(Value::as_str)
                                == Some(card_id.as_str())
                    })
                    .cloned()
            }))
    }

    async fn list_pending_comms_approval_counts_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<HashMap<RoomId, u32>, OwnerError> {
        let guard = self.inner.read().await;
        let mut counts = HashMap::new();
        for (key_org_id, room_id) in guard.comms_rooms.keys() {
            if key_org_id != org_id {
                continue;
            }
            let count = count_pending_comms_approvals_for_room_locked(&guard, org_id, room_id);
            if count > 0 {
                counts.insert(room_id.clone(), count);
            }
        }
        Ok(counts)
    }

    async fn count_pending_comms_approvals_for_room(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<u32, OwnerError> {
        let guard = self.inner.read().await;
        Ok(count_pending_comms_approvals_for_room_locked(
            &guard, org_id, room_id,
        ))
    }

    async fn has_comms_turn_room_action_event(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: &RoomTurnId,
    ) -> Result<bool, OwnerError> {
        let guard = self.inner.read().await;
        Ok(guard
            .comms_events
            .get(&(org_id.clone(), room_id.clone()))
            .is_some_and(|list| {
                list.iter().any(|ev| {
                    ev.turn_id.as_ref() == Some(turn_id)
                        && matches!(
                            ev.event_type.as_str(),
                            "participant_invited"
                                | "room_escalated"
                                | "room_closed"
                                | "question_requested"
                        )
                })
            }))
    }

    async fn prune_comms_turn_deltas(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: &RoomTurnId,
    ) -> Result<u64, OwnerError> {
        let mut guard = self.inner.write().await;
        let key = (org_id.clone(), room_id.clone());
        let Some(events) = guard.comms_events.get_mut(&key) else {
            return Ok(0);
        };
        let before = events.len();
        events.retain(|e| !(e.event_type == "delta_text" && e.turn_id.as_ref() == Some(turn_id)));
        Ok((before - events.len()) as u64)
    }

    async fn create_agent_question(
        &self,
        req: CreateAgentQuestionRecord,
    ) -> Result<AgentQuestionItem, OwnerError> {
        // Mirror Postgres `chk_agent_questions_source_target` invariant strictly.
        match req.source_kind {
            AgentQuestionSourceKind::Chat => {
                if req.chat_session_id.is_none() || req.comms_room_id.is_some() {
                    return Err(OwnerError::Conflict(
                        "chat agent question must specify chat_session_id and no comms_room_id",
                    ));
                }
            }
            AgentQuestionSourceKind::Comms => {
                if req.comms_room_id.is_none() || req.chat_session_id.is_some() {
                    return Err(OwnerError::Conflict(
                        "comms agent question must specify comms_room_id and no chat_session_id",
                    ));
                }
            }
        }

        let mut guard = self.inner.write().await;
        if req.source_kind == AgentQuestionSourceKind::Comms
            && let Some(ref room_id) = req.comms_room_id
        {
            let Some(room) = guard
                .comms_rooms
                .get(&(req.org_id.clone(), room_id.clone()))
            else {
                return Err(OwnerError::NotFound("comms room not found"));
            };
            if room.status.is_closed() {
                return Err(OwnerError::Conflict(COMMS_ERR_ROOM_CLOSED));
            }
        }
        let key = (req.org_id.clone(), req.id.clone());
        if guard.agent_questions.contains_key(&key) {
            return Err(OwnerError::Conflict("agent question already exists"));
        }
        if let Some(ref card_id) = req.escalation_card_id {
            let Some(card_rec) = guard
                .decision_cards
                .get(&(req.org_id.clone(), card_id.clone()))
            else {
                return Err(OwnerError::NotFound(
                    "linked escalation decision card not found",
                ));
            };
            if !card_rec.card.is_pending() {
                return Err(OwnerError::Conflict(
                    "linked escalation decision card is already resolved",
                ));
            }
            if guard
                .agent_questions
                .values()
                .any(|q| q.org_id == req.org_id && q.escalation_card_id.as_ref() == Some(card_id))
            {
                return Err(OwnerError::Conflict(
                    "agent question already exists for escalation card",
                ));
            }
        }
        let now = Utc::now();
        let item = AgentQuestionItem {
            id: req.id,
            org_id: req.org_id,
            source_kind: req.source_kind,
            chat_session_id: req.chat_session_id,
            comms_room_id: req.comms_room_id,
            comms_room_title: req.comms_room_title,
            turn_id: req.turn_id,
            escalation_card_id: req.escalation_card_id,
            asked_by_agent_id: req.asked_by_agent_id,
            asked_by_agent_name: req.asked_by_agent_name,
            title: req.title,
            context: req.context,
            questions: req.questions,
            status: AgentQuestionStatus::Pending,
            answers: None,
            answer_note: None,
            answered_at: None,
            created_at: now,
            updated_at: now,
        };
        guard.agent_questions.insert(key, item.clone());
        Ok(item)
    }

    async fn get_agent_question(
        &self,
        org_id: &OrgId,
        question_id: &str,
    ) -> Result<Option<AgentQuestionItem>, OwnerError> {
        let guard = self.inner.read().await;
        Ok(guard
            .agent_questions
            .get(&(org_id.clone(), question_id.to_string()))
            .cloned())
    }

    async fn list_agent_questions_for_chat(
        &self,
        org_id: &OrgId,
        chat_session_id: &ChatSessionId,
    ) -> Result<Vec<AgentQuestionItem>, OwnerError> {
        let guard = self.inner.read().await;
        let mut out: Vec<AgentQuestionItem> = guard
            .agent_questions
            .values()
            .filter(|q| &q.org_id == org_id && q.chat_session_id.as_ref() == Some(chat_session_id))
            .cloned()
            .collect();
        out.sort_by(|a, b| {
            a.created_at
                .cmp(&b.created_at)
                .then_with(|| a.id.cmp(&b.id))
        });
        Ok(out)
    }

    async fn list_agent_questions_for_room(
        &self,
        org_id: &OrgId,
        comms_room_id: &RoomId,
    ) -> Result<Vec<AgentQuestionItem>, OwnerError> {
        let guard = self.inner.read().await;
        let mut out: Vec<AgentQuestionItem> = guard
            .agent_questions
            .values()
            .filter(|q| &q.org_id == org_id && q.comms_room_id.as_ref() == Some(comms_room_id))
            .cloned()
            .collect();
        out.sort_by(|a, b| {
            a.created_at
                .cmp(&b.created_at)
                .then_with(|| a.id.cmp(&b.id))
        });
        Ok(out)
    }

    async fn list_pending_agent_questions_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<AgentQuestionItem>, OwnerError> {
        let guard = self.inner.read().await;
        let mut out: Vec<AgentQuestionItem> = guard
            .agent_questions
            .values()
            .filter(|q| &q.org_id == org_id && q.status == AgentQuestionStatus::Pending)
            .cloned()
            .collect();
        out.sort_by(|a, b| {
            b.created_at
                .cmp(&a.created_at)
                .then_with(|| b.id.cmp(&a.id))
        });
        Ok(out)
    }

    async fn find_agent_question_by_escalation_card(
        &self,
        org_id: &OrgId,
        escalation_card_id: &DecisionCardId,
    ) -> Result<Option<AgentQuestionItem>, OwnerError> {
        let guard = self.inner.read().await;
        Ok(guard
            .agent_questions
            .values()
            .find(|q| {
                &q.org_id == org_id && q.escalation_card_id.as_ref() == Some(escalation_card_id)
            })
            .cloned())
    }

    async fn answer_agent_question_atomic(
        &self,
        org_id: &OrgId,
        question_id: &str,
        answers: Vec<AgentQuestionAnswer>,
        note: Option<String>,
        _answered_by_user_id: &str,
        linked_card: Option<&LinkedEscalationCardResolution>,
    ) -> Result<Option<AgentQuestionItem>, OwnerError> {
        let mut guard = self.inner.write().await;
        let q_key = (org_id.clone(), question_id.to_string());
        let Some((source_kind, comms_room_id, escalation_card_id, status)) =
            guard.agent_questions.get(&q_key).map(|q| {
                (
                    q.source_kind,
                    q.comms_room_id.clone(),
                    q.escalation_card_id.clone(),
                    q.status,
                )
            })
        else {
            return Ok(None);
        };

        if source_kind == AgentQuestionSourceKind::Comms {
            let Some(ref room_id) = comms_room_id else {
                return Err(OwnerError::Conflict(COMMS_ERR_ROOM_CLOSED));
            };
            let Some(room) = guard.comms_rooms.get(&(org_id.clone(), room_id.clone())) else {
                return Err(OwnerError::Conflict(COMMS_ERR_ROOM_CLOSED));
            };
            if room.status.is_closed() {
                return Err(OwnerError::Conflict(COMMS_ERR_ROOM_CLOSED));
            }
            let enforce_resume_turn_limit = linked_card.is_some() || escalation_card_id.is_none();
            if enforce_resume_turn_limit {
                let will_resume = match escalation_card_id.as_ref() {
                    Some(cid) => {
                        matches!(
                            room.status,
                            CommsRoomStatus::NeedsOwnerInput | CommsRoomStatus::Paused
                        ) && room.escalation_card_id.as_ref() == Some(cid)
                    }
                    None => {
                        room.status == CommsRoomStatus::NeedsOwnerInput
                            && room.escalation_card_id.is_none()
                    }
                };
                if will_resume {
                    extend_turn_limit_if_exhausted(
                        room.turn_count,
                        room.turn_limit,
                        COMMS_ROOM_CONTINUE_TURN_INCREMENT,
                    )?;
                }
            }
        }

        if status != AgentQuestionStatus::Pending {
            return Ok(None);
        }
        if let Some(linked) = linked_card {
            resolve_decision_card_in_state(&mut guard, org_id, &linked.card_id, &linked.input)?;
        }
        let Some(existing) = guard.agent_questions.get_mut(&q_key) else {
            return Ok(None);
        };
        let now = Utc::now();
        existing.status = AgentQuestionStatus::Answered;
        existing.answers = Some(answers);
        existing.answer_note = note;
        existing.answered_at = Some(now);
        existing.updated_at = advance_timestamp(existing.updated_at, now);
        Ok(Some(existing.clone()))
    }

    async fn dismiss_agent_question_atomic(
        &self,
        org_id: &OrgId,
        question_id: &str,
        _dismissed_by_user_id: &str,
        linked_card: Option<&LinkedEscalationCardResolution>,
    ) -> Result<Option<AgentQuestionItem>, OwnerError> {
        let mut guard = self.inner.write().await;
        let q_key = (org_id.clone(), question_id.to_string());
        if guard
            .agent_questions
            .get(&q_key)
            .is_none_or(|q| q.status != AgentQuestionStatus::Pending)
        {
            return Ok(None);
        }
        if let Some(linked) = linked_card {
            resolve_decision_card_in_state(&mut guard, org_id, &linked.card_id, &linked.input)?;
        }
        let Some(existing) = guard.agent_questions.get_mut(&q_key) else {
            return Ok(None);
        };
        let now = Utc::now();
        existing.status = AgentQuestionStatus::Dismissed;
        existing.answered_at = Some(now);
        existing.updated_at = advance_timestamp(existing.updated_at, now);
        Ok(Some(existing.clone()))
    }

    async fn reopen_agent_question_after_delivery_error(
        &self,
        org_id: &OrgId,
        question_id: &str,
    ) -> Result<Option<AgentQuestionItem>, OwnerError> {
        let mut guard = self.inner.write().await;
        let q_key = (org_id.clone(), question_id.to_string());
        let Some((source_kind, comms_room_id, has_escalation_card, status)) =
            guard.agent_questions.get(&q_key).map(|q| {
                (
                    q.source_kind,
                    q.comms_room_id.clone(),
                    q.escalation_card_id.is_some(),
                    q.status,
                )
            })
        else {
            return Ok(None);
        };
        if status != AgentQuestionStatus::Answered || has_escalation_card {
            return Ok(None);
        }
        let room_closed_or_missing = if source_kind == AgentQuestionSourceKind::Comms {
            comms_room_id.as_ref().is_none_or(|rid| {
                guard
                    .comms_rooms
                    .get(&(org_id.clone(), rid.clone()))
                    .is_none_or(|r| r.status.is_closed())
            })
        } else {
            false
        };
        let Some(existing) = guard.agent_questions.get_mut(&q_key) else {
            return Ok(None);
        };
        let now = Utc::now();
        if room_closed_or_missing {
            existing.status = AgentQuestionStatus::Dismissed;
            existing.answers = None;
            existing.answer_note = None;
            existing.answered_at = existing.answered_at.or(Some(now));
            existing.updated_at = advance_timestamp(existing.updated_at, now);
        } else {
            existing.status = AgentQuestionStatus::Pending;
            existing.answers = None;
            existing.answer_note = None;
            existing.answered_at = None;
            existing.updated_at = advance_timestamp(existing.updated_at, now);
        }
        Ok(Some(existing.clone()))
    }
}

fn resolve_decision_card_in_state(
    state: &mut MemoryOwnerState,
    org_id: &OrgId,
    card_id: &DecisionCardId,
    input: &ResolveDecisionCardInput,
) -> Result<ResolveDecisionCardOutcome, OwnerError> {
    let key = (org_id.clone(), card_id.clone());
    let Some(existing) = state.decision_cards.get(&key).cloned() else {
        return Err(OwnerError::NotFound("decision card not found"));
    };

    let now = Utc::now();
    let plan = resolve_locked_decision_card(&existing.card, &existing.inbox_metadata, input, now)?;

    let (updated_card, updated_meta, answer_text, should_unblock, hold_reconciliation) = match plan
    {
        DecisionCardResolutionPlan::FollowUpPending {
            card,
            inbox_metadata,
        } => {
            let next_record = DecisionCardRecord {
                card,
                inbox_metadata,
                created_at: existing.created_at,
                resolved_at: None,
            };
            state.decision_cards.insert(key, next_record.clone());
            return Ok(ResolveDecisionCardOutcome {
                record: next_record,
                answered_questions: 0,
                ticket_unblocked: false,
            });
        }
        DecisionCardResolutionPlan::Resolved {
            card,
            inbox_metadata,
            answer_text,
            should_unblock,
            hold_reconciliation,
        } => (
            card,
            inbox_metadata,
            answer_text,
            should_unblock,
            hold_reconciliation,
        ),
    };

    // Reconcile linked unknown-outcome hold execution run atomically before committing card.
    if let Some(ref target) = hold_reconciliation {
        let target_outcome = ExecutionOutcome::from(target.terminal_outcome);
        if let Some(ref exec_id) = target.execution_id {
            let run_key = (org_id.clone(), exec_id.clone());
            let Some(run) = state.executions.get_mut(&run_key) else {
                return Err(OwnerError::Conflict(
                    "linked unknown-outcome hold execution not found",
                ));
            };
            if run.record.outcome() == ExecutionOutcome::UnknownHold {
                let reconciled = ExecutionRecord::from_persisted(
                    run.record.execution_id().clone(),
                    run.record.org_id().clone(),
                    run.record.project_id().clone(),
                    run.record.ticket_id().clone(),
                    run.record.ancestor_ticket_ids().to_vec(),
                    run.record.agent_id().clone(),
                    run.record.host_id().cloned(),
                    target_outcome,
                    run.record.stop_requested(),
                    run.record.hold_reason().map(str::to_string),
                    Some(target.note.clone()),
                )
                .map_err(|_| OwnerError::Internal)?;
                run.record = reconciled;
                run.finished_at = Some(now);
                run.updated_at = now;
            } else if run.record.outcome() != target_outcome {
                return Err(OwnerError::Conflict(
                    "linked execution is not in unknown_hold and cannot be reconciled",
                ));
            }
        } else if let Some(ticket_id) = updated_card.ticket_id() {
            for run in state.executions.values_mut() {
                if run.record.org_id() == org_id
                    && run.record.ticket_id() == ticket_id
                    && run.record.outcome() == ExecutionOutcome::UnknownHold
                    && let Ok(reconciled) = ExecutionRecord::from_persisted(
                        run.record.execution_id().clone(),
                        run.record.org_id().clone(),
                        run.record.project_id().clone(),
                        run.record.ticket_id().clone(),
                        run.record.ancestor_ticket_ids().to_vec(),
                        run.record.agent_id().clone(),
                        run.record.host_id().cloned(),
                        target_outcome,
                        run.record.stop_requested(),
                        run.record.hold_reason().map(str::to_string),
                        Some(target.note.clone()),
                    )
                {
                    run.record = reconciled;
                    run.finished_at = Some(now);
                    run.updated_at = now;
                }
            }
        }
    }

    let next_record = DecisionCardRecord {
        card: updated_card.clone(),
        inbox_metadata: updated_meta,
        created_at: existing.created_at,
        resolved_at: Some(now),
    };
    state.decision_cards.insert(key, next_record.clone());

    // Atomically answer linked pending questions (mirroring Postgres self-answer guard).
    let mut answered_questions = 0u64;
    for q in state.pending_questions.values_mut() {
        if &q.org_id == org_id
            && q.decision_card_id.as_ref() == Some(card_id)
            && q.status == PendingQuestionStatus::Pending
            && q.asked_by
                .as_ref()
                .is_none_or(|a| !a.as_str().eq_ignore_ascii_case(&input.operator_id))
        {
            q.status = PendingQuestionStatus::Answered;
            q.answer = Some(answer_text.clone());
            q.answered_by = Some(input.operator_id.clone());
            q.answered_at = Some(now);
            q.updated_at = now;
            answered_questions += 1;
        }
    }

    // Atomically unblock linked blocked ticket when owner accepted or selected an alternative
    // and no other pending questions or unresolved decision cards remain on the ticket.
    let mut ticket_unblocked = false;
    if let Some(ticket_id) = updated_card.ticket_id() {
        let has_other_pending_q = state.pending_questions.values().any(|q| {
            &q.org_id == org_id
                && q.ticket_id.as_ref() == Some(ticket_id)
                && q.status == PendingQuestionStatus::Pending
        });
        let has_other_pending_cards = state.decision_cards.values().any(|rec| {
            rec.card.org_id() == org_id
                && rec.card.ticket_id() == Some(ticket_id)
                && rec.card.is_pending()
        });
        let ticket_key = (org_id.clone(), ticket_id.clone());
        let has_rejection_hold = state.ticket_rejection_holds.contains(&ticket_key);
        let mut set_rejection_hold = false;
        let mut clear_rejection_hold = false;
        if let Some(ticket) = state.tickets.get_mut(&ticket_key) {
            if should_unblock
                && !has_other_pending_q
                && !has_other_pending_cards
                && !has_rejection_hold
                && ticket.workflow.stage() == TicketStage::Blocked
                && ticket.workflow.unblock().is_ok()
            {
                ticket_unblocked = true;
                clear_rejection_hold = true;
            } else if ticket.workflow.stage() != TicketStage::Blocked {
                clear_rejection_hold = true;
            } else if !should_unblock {
                set_rejection_hold = true;
            }
            ticket.updated_at = now;
        }
        if clear_rejection_hold {
            state.ticket_rejection_holds.remove(&ticket_key);
        } else if set_rejection_hold {
            state.ticket_rejection_holds.insert(ticket_key);
        }
    }

    Ok(ResolveDecisionCardOutcome {
        record: next_record,
        answered_questions,
        ticket_unblocked,
    })
}

fn advance_timestamp(prev: DateTime<Utc>, now: DateTime<Utc>) -> DateTime<Utc> {
    let min_next = prev
        .checked_add_signed(ChronoDuration::microseconds(1))
        .unwrap_or(now);
    if now > min_next { now } else { min_next }
}

fn build_memory_org_roster(
    state: &MemoryOwnerState,
    org_id: &OrgId,
) -> Result<OrgRoster, OwnerError> {
    let org = state
        .organizations
        .get(org_id)
        .ok_or(OwnerError::NotFound("organization not found"))?;
    let mut roster = OrgRoster::new();
    roster
        .register_organization(org.clone())
        .map_err(|_| OwnerError::Internal)?;

    let mut pending_leads = Vec::new();
    for ((t_org, _), team) in &state.teams {
        if t_org != org_id {
            continue;
        }
        let base = Team::new(
            team.id().clone(),
            team.org_id().clone(),
            team.name(),
            team.key(),
        )
        .map_err(|_| OwnerError::Internal)?;
        roster
            .register_team(base)
            .map_err(|_| OwnerError::Internal)?;
        if let Some(lead) = team.lead_agent_id() {
            pending_leads.push((team.id().clone(), lead.clone()));
        }
    }

    let mut pending_managers = Vec::new();
    for ((a_org, _), agent) in &state.agents {
        if a_org != org_id {
            continue;
        }
        let base = match agent.host_id() {
            Some(h) => Agent::new_with_host(
                agent.id().clone(),
                agent.org_id().clone(),
                agent.team_id().clone(),
                agent.name(),
                agent.role(),
                agent.runtime(),
                h.clone(),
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
        .map_err(|_| OwnerError::Internal)?
        .with_credentials(agent.credential_grants().iter().cloned())
        .with_permissions(agent.execution_permissions().iter().copied())
        .with_status(agent.status())
        .with_chat_autonomy_mode(agent.chat_autonomy_mode());
        roster
            .register_agent(base)
            .map_err(|_| OwnerError::Internal)?;
        if let Some(mgr) = agent.reports_to() {
            pending_managers.push((agent.id().clone(), mgr.clone()));
        }
    }
    for (aid, mgr) in pending_managers {
        roster
            .set_manager(&aid, Some(mgr))
            .map_err(|_| OwnerError::Internal)?;
    }
    for (tid, lead) in pending_leads {
        roster
            .set_team_lead_hydrated(&tid, Some(lead))
            .map_err(|_| OwnerError::Internal)?;
    }
    Ok(roster)
}

pub(super) fn map_roster_err_to_owner(err: RosterError) -> OwnerError {
    match err {
        RosterError::SelfReporting(_) => OwnerError::BadRequest("agent cannot report to itself"),
        RosterError::ReportingCycle { .. } => {
            OwnerError::BadRequest("assigning this manager would create a reporting cycle")
        }
        RosterError::CrossOrgReporting { .. } => {
            OwnerError::BadRequest("reporting manager must belong to the same organization")
        }
        RosterError::AgentNotFound(_) => OwnerError::NotFound("agent not found in organization"),
        RosterError::TeamNotFound(_) => OwnerError::NotFound("team not found in organization"),
        RosterError::InvalidTeamLead { .. } => {
            OwnerError::BadRequest("team lead must belong to the same organization and team")
        }
        RosterError::AgentNotActive { .. } => {
            OwnerError::BadRequest("referenced agent must be active")
        }
        _ => OwnerError::BadRequest("organization roster invariant violation"),
    }
}

const fn runtime_kind_sort_key(kind: RuntimeKind) -> &'static str {
    match kind {
        RuntimeKind::Codex => "codex",
        RuntimeKind::CursorCloud => "cursor_cloud",
        RuntimeKind::Antigravity => "antigravity",
    }
}

fn count_pending_chat_approvals(
    state: &MemoryOwnerState,
    org_id: &OrgId,
    session_id: &ChatSessionId,
) -> u32 {
    let count = state
        .decision_cards
        .values()
        .filter(|rec| {
            rec.card.org_id() == org_id
                && rec.card.is_pending()
                && rec
                    .inbox_metadata
                    .get("chat_approval")
                    .and_then(|v| v.get("session_id"))
                    .and_then(serde_json::Value::as_str)
                    == Some(session_id.as_str())
        })
        .count();
    u32::try_from(count).unwrap_or(u32::MAX)
}

fn count_pending_chat_questions(
    state: &MemoryOwnerState,
    org_id: &OrgId,
    session_id: &ChatSessionId,
) -> u32 {
    let count = state
        .agent_questions
        .values()
        .filter(|q| {
            &q.org_id == org_id
                && q.status == AgentQuestionStatus::Pending
                && q.chat_session_id.as_ref() == Some(session_id)
        })
        .count();
    u32::try_from(count).unwrap_or(u32::MAX)
}

fn count_pending_comms_approvals_for_room_locked(
    state: &MemoryOwnerState,
    org_id: &OrgId,
    room_id: &RoomId,
) -> u32 {
    let key = (org_id.clone(), room_id.clone());
    let Some(room) = state.comms_rooms.get(&key) else {
        return 0;
    };
    if room.status == CommsRoomStatus::Closed {
        return 0;
    }
    let Some(events) = state.comms_events.get(&key) else {
        return 0;
    };
    let turns = state.comms_turns.get(&key);
    let resolved_cards: HashSet<&str> = events
        .iter()
        .filter(|ev| ev.event_type == "approval_resolved")
        .filter_map(|ev| {
            ev.payload_json
                .get("decision_card_id")
                .and_then(Value::as_str)
        })
        .collect();

    let mut pending_cards: HashSet<&str> = HashSet::new();
    for ev in events {
        if ev.event_type != "approval_requested" {
            continue;
        }
        let Some(card_id) = ev
            .payload_json
            .get("decision_card_id")
            .and_then(Value::as_str)
            .filter(|s| !s.trim().is_empty())
        else {
            continue;
        };
        if resolved_cards.contains(card_id) {
            continue;
        }
        if let Some(ref tid) = ev.turn_id {
            let turn_active =
                turns.is_some_and(|list| list.iter().any(|t| &t.id == tid && t.status.is_active()));
            if !turn_active {
                continue;
            }
        }
        pending_cards.insert(card_id);
    }
    u32::try_from(pending_cards.len()).unwrap_or(u32::MAX)
}
