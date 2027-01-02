//! PostgreSQL/SQLx [`OwnerBackend`] implementation backed by [`crate::db::Repositories`].

use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use dispatch_core::{
    Agent, AgentId, AgentStatus, COMMS_ROOM_CONTINUE_TURN_INCREMENT, ChatAutonomyMode,
    ChatMessageId, ChatMessageRole, ChatMessageStatus, ChatScopeKind, ChatSessionId,
    ChatSessionStatus, ChatTurnId, ChatTurnMode, ChatTurnStatus, CommsMessageSenderKind,
    CommsRoomKind, CommsRoomStatus, CommsTurnStatus, DecisionActor, DecisionCard, DecisionCardId,
    DecisionCardKind, DecisionResolution, DecisionResolutionRecord, HostId,
    MAX_ACTIVE_COMMS_ROOMS_PER_AGENT, OrgId, OrgRoster, Organization, Product, ProductId,
    ProductPolicy, ProductStatus, ProjectGuardrails, ProjectId, ProjectScope, RepoIdentifier,
    ReviewGate, RoomId, RoomMessageId, RoomTurnId, RuntimeKind, StopControl, Team, TeamId,
    TicketId, TicketStage, WorkflowError, validate_chat_base_ref, validate_chat_message_content,
    validate_chat_scope_binding, validate_chat_session_title, validate_session_autonomy_override,
};
use serde_json::{Value, json};

use crate::db::review::load_gates_for_ticket_in_tx;
use crate::db::work::{insert_ticket_in_tx, map_ticket_row, split_blocker};
use crate::db::{
    ArtifactReference, DbError, ExecutionRunRecord, LinearTeamStatusMapping, PendingQuestionRecord,
    PersistedStopControls, ProductRecord, ProjectRecord, Repositories, RoutineRecord,
    SavedViewRecord, TicketRecord, agent_status_from_str, agent_status_to_str, map_write_error,
    runtime_kind_from_str, runtime_kind_to_str,
};
use sqlx::{Connection, PgConnection, Row};
use tokio::time::Instant;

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
    CreateAgentQuestionRecord, DECISION_CARD_ALREADY_RESOLVED_ERR, DecisionCardRecord,
    DecisionCardResolutionPlan, EnqueueChatTurnInput, EnqueueCommsTurnInput,
    EscalateCommsRoomInput, EscalateCommsRoomResult, HostPairingTokenRecord,
    LinkedEscalationCardResolution, LinkedHostRecord, NewChatSessionInput, NewCommsRoomInput,
    OWNER_ERR_TRANSIENT_DB_CONFLICT, OrgRuntimeModelPolicyRecord, OwnerBackend, ProductMutation,
    ProductPolicyMutation, ResolveDecisionCardInput, ResolveDecisionCardOutcome, RoutineMutation,
    RuntimeProviderConfigRecord, TeamMutation, TicketMutation, UpdateLinkedHostInput,
    UpdateLinkedHostPresenceInput, extend_turn_limit_if_exhausted, format_chat_message_preview,
    merge_locked_product_policy, resolve_locked_decision_card, resolve_locked_workflow,
    terminal_chat_event,
};
use super::memory::map_roster_err_to_owner;
use super::types::{
    AgentQuestionAnswer, AgentQuestionItem, AgentQuestionPrompt, AgentQuestionSourceKind,
    AgentQuestionStatus,
};

#[derive(Debug)]
struct LeaseSession {
    conn: PgConnection,
    last_ping_ok_at: Instant,
    lock: Arc<LeaseLock>,
}

// Each connection has its own flag. A delayed result from a dead session must
// never invalidate a replacement connection established by another worker.
#[derive(Debug, Default)]
struct LeaseLock {
    lost: AtomicBool,
}

impl LeaseLock {
    fn invalidate(&self) -> OwnerError {
        self.lost.store(true, Ordering::Release);
        OwnerError::ServiceUnavailable("turn lease advisory lock disconnected")
    }

    fn check(&self, held: Option<bool>) -> Result<bool, OwnerError> {
        match held {
            None => Ok(false), // No matching live claim.
            Some(false) => Err(self.invalidate()),
            Some(true) => Ok(true),
        }
    }
}

/// PostgreSQL-backed [`OwnerBackend`] wired into `AppState::with_postgres`.
#[derive(Debug, Clone)]
pub struct PostgresOwnerBackend {
    repos: Repositories,
    lease_owner: i64,
    lease_session: Arc<tokio::sync::Mutex<Option<LeaseSession>>>,
}

impl PostgresOwnerBackend {
    pub fn new(repos: Repositories) -> Self {
        Self {
            repos,
            lease_owner: rand::random(),
            lease_session: Default::default(),
        }
    }

    // One dedicated session per backend, shared by all its chat and room workers.
    // PostgreSQL releases the advisory lock on disconnect, so startup can distinguish
    // a crashed process from a live peer without waiting out a long approval lease.
    async fn ensure_lease_session(&self) -> Result<Arc<LeaseLock>, OwnerError> {
        const TIMEOUT: Duration = Duration::from_secs(5);
        let timeout = || OwnerError::ServiceUnavailable("turn lease owner timed out");
        let mut session = tokio::time::timeout(TIMEOUT, self.lease_session.lock())
            .await
            .map_err(|_| timeout())?;
        if let Some(current) = session.as_mut()
            && !current.lock.lost.load(Ordering::Acquire)
        {
            if current.last_ping_ok_at.elapsed() < Duration::from_secs(1) {
                return Ok(current.lock.clone());
            }
            // Waiting behind another worker must not consume the ping budget.
            match tokio::time::timeout(TIMEOUT, current.conn.ping()).await {
                Ok(Ok(())) => {
                    current.last_ping_ok_at = Instant::now();
                    return Ok(current.lock.clone());
                }
                Ok(Err(_)) => {}
                Err(_) => {
                    *session = None;
                    return Err(timeout());
                }
            }
        }
        *session = None;
        let conn = tokio::time::timeout(TIMEOUT, self.connect_lease_session())
            .await
            .map_err(|_| timeout())??;
        let lock = Arc::new(LeaseLock::default());
        *session = Some(LeaseSession {
            conn,
            last_ping_ok_at: Instant::now(),
            lock: lock.clone(),
        });
        Ok(lock)
    }

    async fn connect_lease_session(&self) -> Result<PgConnection, OwnerError> {
        // Never return a session-scoped lock to the pool or reserve a pool slot
        // while waiting for a second connection for the claim transaction.
        let mut conn = self
            .repos
            .pool()
            .acquire()
            .await
            .map_err(|e| map_db_err(e.into()))?
            .detach();
        sqlx::query("SET idle_session_timeout = 0")
            .execute(&mut conn)
            .await
            .map_err(|e| map_db_err(e.into()))?;
        // Best effort on non-TCP connections and servers with restricted settings.
        let _ = sqlx::query(
            "SELECT set_config('tcp_keepalives_idle', '15', false),
                    set_config('tcp_keepalives_interval', '5', false),
                    set_config('tcp_keepalives_count', '3', false)",
        )
        .execute(&mut conn)
        .await;
        for attempt in 0..=10 {
            if attempt > 0 {
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
            let locked: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
                .bind(self.lease_owner)
                .fetch_one(&mut conn)
                .await
                .map_err(|e| map_db_err(e.into()))?;
            if locked {
                return Ok(conn);
            }
            if attempt == 0 {
                // A half-open connection can retain this backend's random key.
                // Only signal its exclusive holder, never a shared recovery probe.
                // The bigint namespace stores two unsigned OIDs and objsubid = 1.
                sqlx::query(
                    "SELECT pg_terminate_backend(pid) FROM pg_locks
                     WHERE locktype = 'advisory' AND objsubid = 1
                       AND mode = 'ExclusiveLock' AND granted AND pid <> pg_backend_pid()
                       AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
                       AND classid::bigint = (($1::bigint >> 32) & 4294967295)
                       AND objid::bigint = ($1::bigint & 4294967295)",
                )
                .bind(self.lease_owner)
                .execute(&mut conn)
                .await
                .map_err(|e| map_db_err(e.into()))?;
            }
        }
        Err(OwnerError::ServiceUnavailable(
            "could not establish turn lease owner",
        ))
    }
}

/// Transport, pool and server capacity failures say nothing about the request itself.
fn is_unavailable(err: &sqlx::Error) -> bool {
    match err {
        sqlx::Error::PoolTimedOut | sqlx::Error::PoolClosed | sqlx::Error::Io(_) => true,
        // Connection exception, insufficient resources, and server shutdown or startup.
        sqlx::Error::Database(db) => db.code().is_some_and(|code| {
            ["08", "53", "57P"]
                .iter()
                .any(|class| code.starts_with(class))
        }),
        _ => false,
    }
}

fn map_db_err(err: DbError) -> OwnerError {
    match err {
        DbError::NotFound { entity, .. } => match entity {
            "organization" => OwnerError::NotFound("organization not found"),
            "team" => OwnerError::NotFound("team not found"),
            "product" | "product_policy" => OwnerError::NotFound("product not found"),
            "project" => OwnerError::NotFound("project not found"),
            "ticket" => OwnerError::NotFound("ticket not found"),
            _ => OwnerError::NotFound("resource not found"),
        },
        DbError::Policy(_) => OwnerError::Conflict("policy scope constraint rejected"),
        DbError::Product(_) => OwnerError::BadRequest("invalid product attributes"),
        DbError::Chat(_) => OwnerError::BadRequest("invalid chat session or message attributes"),
        DbError::Conflict(msg) => {
            if msg.contains("idx_products_org_lower_slug") {
                OwnerError::Conflict("a product with this slug already exists in the organization")
            } else {
                OwnerError::Conflict("database constraint conflict")
            }
        }
        DbError::Retryable(_) => OwnerError::Conflict(OWNER_ERR_TRANSIENT_DB_CONFLICT),
        DbError::Workflow(wf_err) => match wf_err {
            WorkflowError::IncompleteBlockerMetadata
            | WorkflowError::BlockedRequiresMetadata
            | WorkflowError::UnexpectedBlockerMetadata => {
                OwnerError::BadRequest("invalid blocker metadata for stage transition")
            }
            WorkflowError::InvalidTransition { .. }
            | WorkflowError::AlreadyBlocked
            | WorkflowError::CannotBlockDone
            | WorkflowError::NotBlocked
            | WorkflowError::MustUnblockFirst
            | WorkflowError::InvalidPriorStage
            | WorkflowError::CompletionRequirementsUnmet
            | WorkflowError::InvalidCompletionStage { .. }
            | WorkflowError::UseCompleteForDone
            | WorkflowError::CodeTicketRequiresPrMerge
            | WorkflowError::NonCodeTicketCannotUseReviewGate
            | WorkflowError::PullRequestMismatch { .. }
            | WorkflowError::ReviewGate(_) => {
                OwnerError::Conflict("ticket workflow transition rejected")
            }
        },
        DbError::Id(_) => OwnerError::BadRequest("invalid resource identifier"),
        DbError::Sqlx(err) if is_unavailable(&err) => {
            tracing::warn!(error = %err, "postgres owner backend unavailable");
            OwnerError::ServiceUnavailable("database temporarily unavailable, please retry")
        }
        other => {
            tracing::error!(error = %other, "postgres owner backend error");
            OwnerError::Internal
        }
    }
}

#[async_trait]
impl OwnerBackend for PostgresOwnerBackend {
    async fn list_organizations(&self) -> Result<Vec<Organization>, OwnerError> {
        self.repos
            .roster()
            .list_organizations()
            .await
            .map_err(map_db_err)
    }

    async fn get_organization(&self, org_id: &OrgId) -> Result<Option<Organization>, OwnerError> {
        self.repos
            .roster()
            .get_organization(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_agents_for_org(&self, org_id: &OrgId) -> Result<Vec<Agent>, OwnerError> {
        self.repos
            .roster()
            .list_agents_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn get_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<Agent>, OwnerError> {
        self.repos
            .roster()
            .get_agent(org_id, agent_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_products_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ProductRecord>, OwnerError> {
        self.repos
            .policy()
            .list_products_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn get_product(
        &self,
        org_id: &OrgId,
        product_id: &ProductId,
    ) -> Result<Option<ProductRecord>, OwnerError> {
        self.repos
            .policy()
            .get_product(org_id, product_id)
            .await
            .map_err(map_db_err)
    }

    async fn create_product_with_policy(
        &self,
        product: &Product,
        policy: &ProductPolicy,
        auto_merge_repos: &[String],
    ) -> Result<ProductRecord, OwnerError> {
        self.repos
            .policy()
            .create_product_with_policy(product, policy, auto_merge_repos)
            .await
            .map_err(map_db_err)
    }

    async fn mutate_product(
        &self,
        org_id: &OrgId,
        product_id: &ProductId,
        mutation: &ProductMutation,
    ) -> Result<Option<ProductRecord>, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Lock product row exclusively first (top-down order: products -> projects -> execution_runs).
        let Some(existing) =
            crate::db::policy::lock_product_for_update_in_tx(&mut tx, org_id, product_id)
                .await
                .map_err(map_db_err)?
        else {
            return Ok(None);
        };

        if mutation.status == Some(ProductStatus::Archived) {
            // Lock all child projects in deterministic order BEFORE checking execution_runs so
            // concurrent `insert_execution_run` (`products FOR SHARE` -> `projects FOR SHARE`)
            // strictly serializes with archiving.
            sqlx::query(
                r#"
                SELECT id
                FROM projects
                WHERE org_id = $1 AND product_id = $2
                ORDER BY id ASC
                FOR NO KEY UPDATE
                "#,
            )
            .bind(org_id.as_str())
            .bind(product_id.as_str())
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;

            let active_exec = sqlx::query(
                r#"
                SELECT er.id
                FROM execution_runs er
                INNER JOIN projects p
                    ON p.org_id = er.org_id AND p.id = er.project_id
                WHERE p.org_id = $1
                  AND p.product_id = $2
                  AND er.outcome IN ('running', 'cancelling', 'unknown_hold')
                LIMIT 1
                "#,
            )
            .bind(org_id.as_str())
            .bind(product_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            if active_exec.is_some() {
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

        let updated = crate::db::policy::update_product_in_tx(&mut tx, &next_product)
            .await
            .map_err(map_db_err)?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(Some(updated))
    }

    async fn list_product_policies_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ProductPolicy>, OwnerError> {
        self.repos
            .policy()
            .list_product_policies_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_projects_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ProjectRecord>, OwnerError> {
        self.repos
            .work()
            .list_projects_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn get_project(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<Option<ProjectRecord>, OwnerError> {
        self.repos
            .work()
            .get_project(org_id, project_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_tickets_for_org(&self, org_id: &OrgId) -> Result<Vec<TicketRecord>, OwnerError> {
        self.repos
            .work()
            .list_tickets_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn get_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<TicketRecord>, OwnerError> {
        self.repos
            .work()
            .get_ticket(org_id, ticket_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_child_tickets(
        &self,
        org_id: &OrgId,
        parent_ticket_id: &TicketId,
    ) -> Result<Vec<TicketRecord>, OwnerError> {
        self.repos
            .work()
            .list_child_tickets(org_id, parent_ticket_id)
            .await
            .map_err(map_db_err)
    }

    async fn create_ticket(&self, ticket: &TicketRecord) -> Result<(), OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Lock parent product FOR SHARE first (top-down: products -> projects -> tickets) so
        // concurrent archiving cannot race with ticket creation.
        let Some(product_record) = crate::db::policy::lock_product_for_share_in_tx(
            &mut tx,
            &ticket.org_id,
            &ticket.product_id,
        )
        .await
        .map_err(map_db_err)?
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };
        if product_record.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot create tickets under an archived product",
            ));
        }

        // Lock the target project row `FOR SHARE` inside the same transaction as the ticket
        // insert so concurrent project completion/cancellation cannot race with ticket creation.
        let project_row = sqlx::query(
            r#"
            SELECT product_id, status
            FROM projects
            WHERE org_id = $1 AND id = $2
            FOR SHARE
            "#,
        )
        .bind(ticket.org_id.as_str())
        .bind(ticket.project_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let Some(project_row) = project_row else {
            return Err(OwnerError::NotFound("project not found in organization"));
        };
        let project_product_id: String = project_row
            .try_get("product_id")
            .map_err(|e| map_db_err(e.into()))?;
        if project_product_id != ticket.product_id.as_str() {
            return Err(OwnerError::BadRequest(
                "project does not belong to the specified product",
            ));
        }
        let project_status: String = project_row
            .try_get("status")
            .map_err(|e| map_db_err(e.into()))?;
        if matches!(project_status.as_str(), "completed" | "cancelled") {
            return Err(OwnerError::Conflict(
                "cannot create tickets under a completed or cancelled project",
            ));
        }

        insert_ticket_in_tx(&mut tx, ticket)
            .await
            .map_err(map_db_err)?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(())
    }

    async fn mutate_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        mutation: &TicketMutation,
    ) -> Result<bool, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // 0. Discover parent product_id without locking, then lock `products FOR SHARE` FIRST
        //    to preserve top-down lock order (`products` -> `tickets`) and reject mutations on
        //    archived products.
        let product_lookup = sqlx::query(
            r#"
            SELECT product_id
            FROM tickets
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        let Some(product_lookup) = product_lookup else {
            return Ok(false);
        };
        let lookup_product_id = ProductId::new(
            product_lookup
                .try_get::<String, _>("product_id")
                .map_err(|e| map_db_err(e.into()))?,
        )
        .map_err(|e| map_db_err(e.into()))?;
        let Some(product_record) =
            crate::db::policy::lock_product_for_share_in_tx(&mut tx, org_id, &lookup_product_id)
                .await
                .map_err(map_db_err)?
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };
        if product_record.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot modify tickets under an archived product",
            ));
        }

        // 1. Lock the ticket row exclusively so concurrent stage/metadata updates serialize.
        let existing_row = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, parent_ticket_id, assigned_agent_id,
                linear_issue_id, title, description, kind, stage,
                blocker_reason, blocker_owner, blocker_next_action, blocker_prior_stage,
                created_at, updated_at
            FROM tickets
            WHERE org_id = $1 AND id = $2
            FOR UPDATE
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let Some(existing_row) = existing_row else {
            return Ok(false);
        };
        let existing = map_ticket_row(&existing_row).map_err(map_db_err)?;
        if existing.product_id != lookup_product_id {
            return Err(OwnerError::Conflict(
                "ticket product binding changed concurrently",
            ));
        }

        // 2. Validate assignee inside the same transaction if assigning an agent.
        if let Some(Some(ref agent_id)) = mutation.assign_agent {
            let agent_exists = sqlx::query(
                r#"
                SELECT 1
                FROM agents
                WHERE org_id = $1 AND id = $2
                FOR SHARE
                "#,
            )
            .bind(org_id.as_str())
            .bind(agent_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            if agent_exists.is_none() {
                return Err(OwnerError::BadRequest(
                    "assigned agent does not exist in organization",
                ));
            }
        }

        // 3. When transitioning into `Done`, lock all linked `review_gates` `FOR UPDATE` in
        // deterministic `(repository, pr_number)` order inside this exact same transaction so
        // concurrent head advances, dismissals, or `changes_requested` reviews cannot race.
        let linked_gates = if mutation.workflow.targets_done() {
            load_gates_for_ticket_in_tx(&mut tx, org_id, ticket_id, true)
                .await
                .map_err(map_db_err)?
        } else {
            Vec::new()
        };

        let next_workflow =
            resolve_locked_workflow(&existing.workflow, &mutation.workflow, &linked_gates)?;

        let next_title = mutation.title.as_deref().unwrap_or(&existing.title);
        let next_description = mutation
            .description
            .as_deref()
            .unwrap_or(&existing.description);
        let next_agent: Option<&str> = match &mutation.assign_agent {
            Some(Some(id)) => Some(id.as_str()),
            Some(None) => None,
            None => existing.assigned_agent_id.as_ref().map(AgentId::as_str),
        };
        let (b_reason, b_owner, b_next, b_prior) = split_blocker(next_workflow.blocker());

        sqlx::query(
            r#"
            UPDATE tickets
            SET
                title = $3,
                description = $4,
                assigned_agent_id = $5,
                stage = $6,
                blocker_reason = $7,
                blocker_owner = $8,
                blocker_next_action = $9,
                blocker_prior_stage = $10,
                decision_rejection_hold = CASE WHEN stage = 'blocked' AND $6 = 'blocked' THEN decision_rejection_hold ELSE FALSE END,
                updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .bind(next_title)
        .bind(next_description)
        .bind(next_agent)
        .bind(next_workflow.stage().as_str())
        .bind(b_reason)
        .bind(b_owner)
        .bind(b_next)
        .bind(b_prior)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(true)
    }

    async fn list_active_execution_runs_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ExecutionRunRecord>, OwnerError> {
        self.repos
            .work()
            .list_active_execution_run_records_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_execution_runs_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<ExecutionRunRecord>, OwnerError> {
        self.repos
            .work()
            .list_execution_run_records_for_ticket(org_id, ticket_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_stop_controls(
        &self,
        org_id: &OrgId,
    ) -> Result<PersistedStopControls, OwnerError> {
        self.repos
            .work()
            .list_stop_controls(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn set_ticket_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        control: &StopControl,
    ) -> Result<u64, OwnerError> {
        self.repos
            .work()
            .set_ticket_stop(org_id, ticket_id, control)
            .await
            .map_err(map_db_err)
    }

    async fn clear_ticket_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<bool, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let lookup = sqlx::query("SELECT product_id FROM tickets WHERE org_id = $1 AND id = $2")
            .bind(org_id.as_str())
            .bind(ticket_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
        let Some(lookup) = lookup else {
            return Err(OwnerError::NotFound("ticket not found"));
        };
        let lookup_product_id = ProductId::new(
            lookup
                .try_get::<String, _>("product_id")
                .map_err(|e| map_db_err(e.into()))?,
        )
        .map_err(|e| map_db_err(e.into()))?;

        // Lock parent product FOR SHARE first (top-down: products -> tickets -> stop_controls).
        let Some(product_record) =
            crate::db::policy::lock_product_for_share_in_tx(&mut tx, org_id, &lookup_product_id)
                .await
                .map_err(map_db_err)?
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };
        if product_record.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot resume tickets under an archived product",
            ));
        }

        let locked_ticket =
            sqlx::query("SELECT product_id FROM tickets WHERE org_id = $1 AND id = $2 FOR SHARE")
                .bind(org_id.as_str())
                .bind(ticket_id.as_str())
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| map_db_err(e.into()))?;
        let Some(locked_ticket) = locked_ticket else {
            return Err(OwnerError::NotFound("ticket not found"));
        };
        let locked_product_id: String = locked_ticket
            .try_get("product_id")
            .map_err(|e| map_db_err(e.into()))?;
        if locked_product_id != lookup_product_id.as_str() {
            return Err(OwnerError::Conflict(
                "ticket product binding changed concurrently",
            ));
        }

        let res = sqlx::query(
            r#"
            DELETE FROM stop_controls
            WHERE org_id = $1 AND scope = 'ticket' AND ticket_id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(res.rows_affected() > 0)
    }

    async fn list_pending_decision_cards(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<DecisionCard>, OwnerError> {
        self.repos
            .decisions()
            .list_pending_decision_cards(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_pending_questions(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<PendingQuestionRecord>, OwnerError> {
        self.repos
            .decisions()
            .list_pending_questions(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_questions_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<PendingQuestionRecord>, OwnerError> {
        self.repos
            .decisions()
            .list_questions_for_ticket(org_id, ticket_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_review_gates_for_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Vec<ReviewGate>, OwnerError> {
        self.repos
            .review_gates()
            .list_gates_for_ticket(org_id, ticket_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_saved_views_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<SavedViewRecord>, OwnerError> {
        self.repos
            .saved_views()
            .list_saved_views_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn create_saved_view(&self, view: &SavedViewRecord) -> Result<(), OwnerError> {
        self.repos
            .saved_views()
            .create_saved_view(view)
            .await
            .map_err(map_db_err)
    }

    async fn delete_saved_view(&self, org_id: &OrgId, view_id: &str) -> Result<bool, OwnerError> {
        self.repos
            .saved_views()
            .delete_saved_view(org_id, view_id)
            .await
            .map_err(map_db_err)
    }

    async fn get_product_policy(
        &self,
        org_id: &OrgId,
        product_id: &ProductId,
    ) -> Result<Option<ProductPolicy>, OwnerError> {
        self.repos
            .policy()
            .get_product_policy(org_id, product_id)
            .await
            .map_err(map_db_err)
    }

    async fn list_teams_for_org(&self, org_id: &OrgId) -> Result<Vec<Team>, OwnerError> {
        self.repos
            .roster()
            .list_teams_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn mutate_team(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        mutation: &TeamMutation,
    ) -> Result<Option<Team>, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        sqlx::query("SELECT id FROM organizations WHERE id = $1 FOR NO KEY UPDATE")
            .bind(org_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let existing_row = sqlx::query(
            r#"
            SELECT id, org_id, name, team_key, lead_agent_id
            FROM teams
            WHERE org_id = $1 AND id = $2
            FOR NO KEY UPDATE
            "#,
        )
        .bind(org_id.as_str())
        .bind(team_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let Some(existing_row) = existing_row else {
            return Ok(None);
        };

        let current_name: String = existing_row
            .try_get("name")
            .map_err(|e| map_db_err(e.into()))?;
        let current_key: String = existing_row
            .try_get("team_key")
            .map_err(|e| map_db_err(e.into()))?;
        let current_lead: Option<String> = existing_row
            .try_get("lead_agent_id")
            .map_err(|e| map_db_err(e.into()))?;

        let next_lead_id: Option<AgentId> = match &mutation.lead_agent_id {
            Some(opt) => {
                let mut roster = load_pg_org_roster_in_tx(&mut tx, org_id).await?;
                roster
                    .set_team_lead(team_id, opt.clone())
                    .map_err(map_roster_err_to_owner)?;
                opt.clone()
            }
            None => current_lead
                .map(AgentId::new)
                .transpose()
                .map_err(|e| map_db_err(e.into()))?,
        };

        let next_name = mutation.name.as_deref().unwrap_or(current_name.as_str());

        sqlx::query(
            r#"
            UPDATE teams
            SET name = $3, lead_agent_id = $4, updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(team_id.as_str())
        .bind(next_name)
        .bind(next_lead_id.as_ref().map(AgentId::as_str))
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;

        let mut team = Team::new(team_id.clone(), org_id.clone(), next_name, current_key)
            .map_err(|_| OwnerError::Internal)?;
        if let Some(lead) = next_lead_id {
            team = team.with_lead(lead);
        }
        Ok(Some(team))
    }

    async fn list_agent_metadata_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<HashMap<AgentId, AgentMetadata>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT id, model, profile, updated_at
            FROM agents
            WHERE org_id = $1
            ORDER BY id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let mut out = HashMap::with_capacity(rows.len());
        for row in rows {
            let id = AgentId::new(
                row.try_get::<String, _>("id")
                    .map_err(|e| map_db_err(e.into()))?,
            )
            .map_err(|e| map_db_err(e.into()))?;
            out.insert(
                id,
                AgentMetadata {
                    model: row.try_get("model").map_err(|e| map_db_err(e.into()))?,
                    profile: row.try_get("profile").map_err(|e| map_db_err(e.into()))?,
                    updated_at: row
                        .try_get("updated_at")
                        .map_err(|e| map_db_err(e.into()))?,
                },
            );
        }
        Ok(out)
    }

    async fn create_agent(
        &self,
        agent: &Agent,
        model: Option<&str>,
        profile: Option<&str>,
    ) -> Result<(), OwnerError> {
        super::validate_runtime_chat_autonomy(agent.runtime(), agent.chat_autonomy_mode())?;
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let org_exists = sqlx::query("SELECT 1 FROM organizations WHERE id = $1 FOR SHARE")
            .bind(agent.org_id().as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
        if org_exists.is_none() {
            return Err(OwnerError::NotFound("organization not found"));
        }

        let team_exists =
            sqlx::query("SELECT 1 FROM teams WHERE org_id = $1 AND id = $2 FOR SHARE")
                .bind(agent.org_id().as_str())
                .bind(agent.team_id().as_str())
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| map_db_err(e.into()))?;
        if team_exists.is_none() {
            return Err(OwnerError::NotFound("team not found in organization"));
        }

        if let Some(manager_id) = agent.reports_to() {
            let mgr_exists =
                sqlx::query("SELECT 1 FROM agents WHERE org_id = $1 AND id = $2 FOR SHARE")
                    .bind(agent.org_id().as_str())
                    .bind(manager_id.as_str())
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(|e| map_db_err(e.into()))?;
            if mgr_exists.is_none() {
                return Err(OwnerError::NotFound(
                    "reporting manager agent not found in organization",
                ));
            }
        }

        if let Some(host_id) = agent.host_id()
            && !host_id.is_local()
        {
            let host_exists = sqlx::query(
                "SELECT 1 FROM linked_hosts WHERE org_id = $1 AND id = $2 AND status = 'active' FOR SHARE",
            )
            .bind(agent.org_id().as_str())
            .bind(host_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            if host_exists.is_none() {
                return Err(OwnerError::BadRequest(
                    "assigned host_id must be host_local or an active linked host in this organization",
                ));
            }
        }

        let credentials: Vec<String> = agent
            .credential_grants()
            .iter()
            .map(|c| c.as_str().to_string())
            .collect();
        let permissions: Vec<String> = agent
            .execution_permissions()
            .iter()
            .map(|a| crate::db::action_type_to_str(*a).to_string())
            .collect();
        let clean_model = model.map(str::trim).filter(|s| !s.is_empty());
        let clean_profile = profile.map(str::trim).filter(|s| !s.is_empty());
        if let Some(m) = clean_model {
            let policy_row = sqlx::query(
                "SELECT allowed_models FROM org_runtime_model_policies WHERE org_id = $1 AND runtime_kind = $2 FOR SHARE",
            )
            .bind(agent.org_id().as_str())
            .bind(runtime_kind_to_str(agent.runtime()))
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            if let Some(row) = policy_row {
                let allowed: Vec<String> = row
                    .try_get("allowed_models")
                    .map_err(|e| map_db_err(e.into()))?;
                if !crate::hosts::model_allowed_by_policy(m, &allowed) {
                    return Err(OwnerError::BadRequest(
                        "selected model is not permitted by organization model policy",
                    ));
                }
            }
        }

        sqlx::query(
            r#"
            INSERT INTO agents (
                id,
                org_id,
                team_id,
                name,
                role,
                runtime_kind,
                host_id,
                reports_to,
                credential_grants,
                execution_permissions,
                status,
                model,
                profile,
                chat_autonomy_mode
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
            "#,
        )
        .bind(agent.id().as_str())
        .bind(agent.org_id().as_str())
        .bind(agent.team_id().as_str())
        .bind(agent.name())
        .bind(agent.role())
        .bind(runtime_kind_to_str(agent.runtime()))
        .bind(agent.host_id().map(HostId::as_str))
        .bind(agent.reports_to().map(AgentId::as_str))
        .bind(&credentials)
        .bind(&permissions)
        .bind(agent_status_to_str(agent.status()))
        .bind(clean_model)
        .bind(clean_profile)
        .bind(agent.chat_autonomy_mode().as_str())
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(())
    }

    async fn mutate_agent_config(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        mutation: &AgentConfigMutation,
    ) -> Result<bool, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        if mutation.reports_to.is_some() || mutation.team_id.is_some() {
            // Lock organization first in deterministic lock order matching `mutate_team` and
            // `RosterRepository::set_agent_manager` (`organizations` -> `teams` -> `agents`).
            sqlx::query("SELECT id FROM organizations WHERE id = $1 FOR NO KEY UPDATE")
                .bind(org_id.as_str())
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| map_db_err(e.into()))?;
        }

        let existing = sqlx::query(
            r#"
            SELECT team_id, name, role, runtime_kind, host_id, reports_to, status, model, profile, chat_autonomy_mode
            FROM agents
            WHERE org_id = $1 AND id = $2
            FOR NO KEY UPDATE
            "#,
        )
        .bind(org_id.as_str())
        .bind(agent_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let Some(existing) = existing else {
            return Ok(false);
        };

        let current_team: String = existing
            .try_get("team_id")
            .map_err(|e| map_db_err(e.into()))?;
        let current_name: String = existing.try_get("name").map_err(|e| map_db_err(e.into()))?;
        let current_role: String = existing.try_get("role").map_err(|e| map_db_err(e.into()))?;
        let current_runtime: String = existing
            .try_get("runtime_kind")
            .map_err(|e| map_db_err(e.into()))?;
        let current_host: Option<String> = existing
            .try_get("host_id")
            .map_err(|e| map_db_err(e.into()))?;
        let current_reports_to: Option<String> = existing
            .try_get("reports_to")
            .map_err(|e| map_db_err(e.into()))?;
        let current_status: String = existing
            .try_get("status")
            .map_err(|e| map_db_err(e.into()))?;
        let current_model: Option<String> = existing
            .try_get("model")
            .map_err(|e| map_db_err(e.into()))?;
        let current_profile: Option<String> = existing
            .try_get("profile")
            .map_err(|e| map_db_err(e.into()))?;
        let current_autonomy: String = existing
            .try_get("chat_autonomy_mode")
            .map_err(|e| map_db_err(e.into()))?;

        if let Some(ref requested_team) = mutation.team_id {
            let team_exists =
                sqlx::query("SELECT 1 FROM teams WHERE org_id = $1 AND id = $2 FOR SHARE")
                    .bind(org_id.as_str())
                    .bind(requested_team.as_str())
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(|e| map_db_err(e.into()))?;
            if team_exists.is_none() {
                return Err(OwnerError::NotFound("team not found in organization"));
            }
        }

        let next_team_str: &str = mutation
            .team_id
            .as_ref()
            .map(TeamId::as_str)
            .unwrap_or(current_team.as_str());
        let next_runtime_str = mutation
            .runtime_kind
            .map(runtime_kind_to_str)
            .unwrap_or(current_runtime.as_str());
        let next_host: Option<&str> = match &mutation.host_id {
            Some(opt) => opt.as_ref().map(HostId::as_str),
            None => current_host.as_deref(),
        };
        let prev_effective_host = current_host
            .as_deref()
            .unwrap_or(dispatch_core::LOCAL_HOST_ID);
        let next_effective_host = next_host.unwrap_or(dispatch_core::LOCAL_HOST_ID);
        let team_changes = next_team_str != current_team.as_str();
        let host_changes = next_effective_host != prev_effective_host;
        let runtime_changes = next_runtime_str != current_runtime.as_str();
        let next_status_str = mutation
            .status
            .map(agent_status_to_str)
            .unwrap_or(current_status.as_str());

        if team_changes || host_changes || runtime_changes {
            let has_active_run = sqlx::query(
                r#"
                SELECT 1
                FROM execution_runs
                WHERE org_id = $1
                  AND agent_id = $2
                  AND outcome IN ('running', 'cancelling', 'unknown_hold')
                LIMIT 1
                "#,
            )
            .bind(org_id.as_str())
            .bind(agent_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            if has_active_run.is_some() {
                return Err(OwnerError::Conflict(
                    "cannot change team, runtime, or host binding while agent holds an active execution",
                ));
            }
        }

        let reenabling_from_disabled =
            current_status == "disabled" && matches!(next_status_str, "active" | "paused");
        if (host_changes || reenabling_from_disabled)
            && let Some(requested_host) = next_host
            && requested_host != dispatch_core::LOCAL_HOST_ID
        {
            let host_exists = sqlx::query(
                "SELECT 1 FROM linked_hosts WHERE org_id = $1 AND id = $2 AND status = 'active' FOR SHARE",
            )
            .bind(org_id.as_str())
            .bind(requested_host)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            if host_exists.is_none() {
                return Err(OwnerError::BadRequest(
                    "assigned host_id must be host_local or an active linked host in this organization",
                ));
            }
        }

        let next_name: &str = mutation.name.as_deref().unwrap_or(current_name.as_str());
        let next_role: &str = mutation.role.as_deref().unwrap_or(current_role.as_str());
        let next_model: Option<&str> = match &mutation.model {
            Some(opt) => opt.as_deref(),
            None if runtime_changes => None,
            None => current_model.as_deref(),
        };
        let next_profile: Option<&str> = match &mutation.profile {
            Some(opt) => opt.as_deref(),
            None => current_profile.as_deref(),
        };
        let next_autonomy = mutation
            .chat_autonomy_mode
            .map(ChatAutonomyMode::as_str)
            .unwrap_or(current_autonomy.as_str());
        let parsed_next_runtime = runtime_kind_from_str(next_runtime_str).map_err(map_db_err)?;
        let parsed_next_autonomy: ChatAutonomyMode =
            next_autonomy
                .parse()
                .map_err(|e: dispatch_core::ChatError| {
                    map_db_err(DbError::InvalidData(e.to_string()))
                })?;
        super::validate_runtime_chat_autonomy(parsed_next_runtime, parsed_next_autonomy)?;
        if mutation.model.is_some() || runtime_changes {
            let policy_row = sqlx::query(
                "SELECT allowed_models FROM org_runtime_model_policies WHERE org_id = $1 AND runtime_kind = $2 FOR SHARE",
            )
            .bind(org_id.as_str())
            .bind(next_runtime_str)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            if let Some(row) = policy_row {
                let allowed: Vec<String> = row
                    .try_get("allowed_models")
                    .map_err(|e| map_db_err(e.into()))?;
                if !allowed.is_empty() {
                    match next_model.map(str::trim).filter(|s| !s.is_empty()) {
                        None if !runtime_changes => {
                            return Err(OwnerError::BadRequest(
                                "organization model policy requires selecting an allowlisted model",
                            ));
                        }
                        None => {}
                        Some(m) if !crate::hosts::model_allowed_by_policy(m, &allowed) => {
                            return Err(OwnerError::BadRequest(
                                "selected model is not permitted by organization model policy",
                            ));
                        }
                        Some(_) => {}
                    }
                }
            }
        }

        let next_reports_to: Option<String> = match &mutation.reports_to {
            Some(opt) => {
                let mut roster = load_pg_org_roster_in_tx(&mut tx, org_id).await?;
                roster
                    .set_manager(agent_id, opt.clone())
                    .map_err(map_roster_err_to_owner)?;
                opt.as_ref().map(|id| id.as_str().to_string())
            }
            None => current_reports_to,
        };

        if team_changes {
            // Clear lead_agent_id on the previous team if this agent was leading it so the
            // composite (org_id, team_id, lead_agent_id) FK stays valid.
            sqlx::query(
                r#"
                UPDATE teams
                SET lead_agent_id = NULL, updated_at = NOW()
                WHERE org_id = $1 AND id = $2 AND lead_agent_id = $3
                "#,
            )
            .bind(org_id.as_str())
            .bind(current_team.as_str())
            .bind(agent_id.as_str())
            .execute(&mut *tx)
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;

            // Remove the reassigned agent from any `intra_team` comms rooms of their previous
            // team, cancel their queued turns there, and pause any room left with 0 participants.
            let affected_rooms: Vec<String> = sqlx::query_scalar(
                r#"
                SELECT r.id
                FROM agent_comms_rooms r
                JOIN agent_comms_participants p
                  ON p.org_id = r.org_id AND p.room_id = r.id
                WHERE r.org_id = $1
                  AND r.kind = 'intra_team'
                  AND p.agent_id = $2
                ORDER BY r.id ASC
                FOR UPDATE OF r
                "#,
            )
            .bind(org_id.as_str())
            .bind(agent_id.as_str())
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;

            if !affected_rooms.is_empty() {
                let now = Utc::now();
                for affected_room_id in &affected_rooms {
                    sqlx::query(
                        r#"
                        DELETE FROM agent_comms_participants
                        WHERE org_id = $1 AND room_id = $2 AND agent_id = $3
                        "#,
                    )
                    .bind(org_id.as_str())
                    .bind(affected_room_id.as_str())
                    .bind(agent_id.as_str())
                    .execute(&mut *tx)
                    .await
                    .map_err(|e| map_db_err(map_write_error(e)))?;

                    let remaining: i64 = sqlx::query_scalar(
                        r#"
                        SELECT COUNT(*)::BIGINT
                        FROM agent_comms_participants
                        WHERE org_id = $1 AND room_id = $2
                        "#,
                    )
                    .bind(org_id.as_str())
                    .bind(affected_room_id.as_str())
                    .fetch_one(&mut *tx)
                    .await
                    .map_err(|e| map_db_err(e.into()))?;

                    if remaining == 0 {
                        sqlx::query(
                            r#"
                            UPDATE agent_comms_turns
                            SET status = 'cancelled',
                                error_message = 'Target agent moved to a different team',
                                completed_at = $3
                            WHERE org_id = $1 AND room_id = $2 AND status = 'queued'
                            "#,
                        )
                        .bind(org_id.as_str())
                        .bind(affected_room_id.as_str())
                        .bind(now)
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| map_db_err(map_write_error(e)))?;

                        sqlx::query(
                            r#"
                            UPDATE agent_comms_rooms
                            SET status = CASE WHEN status = 'closed' THEN status ELSE 'paused' END,
                                pause_reason = CASE
                                    WHEN status = 'closed' THEN pause_reason
                                    ELSE 'Paused after last team participant moved to a different team'
                                END,
                                updated_at = GREATEST(updated_at + interval '1 microsecond', $3)
                            WHERE org_id = $1 AND id = $2
                            "#,
                        )
                        .bind(org_id.as_str())
                        .bind(affected_room_id.as_str())
                        .bind(now)
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| map_db_err(map_write_error(e)))?;
                    } else {
                        sqlx::query(
                            r#"
                            UPDATE agent_comms_turns
                            SET status = 'cancelled',
                                error_message = 'Target agent moved to a different team',
                                completed_at = $4
                            WHERE org_id = $1
                              AND room_id = $2
                              AND target_agent_id = $3
                              AND status = 'queued'
                            "#,
                        )
                        .bind(org_id.as_str())
                        .bind(affected_room_id.as_str())
                        .bind(agent_id.as_str())
                        .bind(now)
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| map_db_err(map_write_error(e)))?;

                        sqlx::query(
                            r#"
                            UPDATE agent_comms_rooms
                            SET updated_at = GREATEST(updated_at + interval '1 microsecond', $3)
                            WHERE org_id = $1 AND id = $2
                            "#,
                        )
                        .bind(org_id.as_str())
                        .bind(affected_room_id.as_str())
                        .bind(now)
                        .execute(&mut *tx)
                        .await
                        .map_err(|e| map_db_err(map_write_error(e)))?;
                    }
                }
            }
        }

        sqlx::query(
            r#"
            UPDATE agents
            SET
                team_id = $3,
                name = $4,
                role = $5,
                runtime_kind = $6,
                host_id = $7,
                reports_to = $8,
                status = $9,
                model = $10,
                profile = $11,
                chat_autonomy_mode = $12,
                updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(agent_id.as_str())
        .bind(next_team_str)
        .bind(next_name)
        .bind(next_role)
        .bind(next_runtime_str)
        .bind(next_host)
        .bind(next_reports_to.as_deref())
        .bind(next_status_str)
        .bind(next_model)
        .bind(next_profile)
        .bind(next_autonomy)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        if runtime_changes || host_changes {
            sqlx::query("DELETE FROM agent_harness_auth WHERE org_id = $1 AND agent_id = $2")
                .bind(org_id.as_str())
                .bind(agent_id.as_str())
                .execute(&mut *tx)
                .await
                .map_err(|e| map_db_err(e.into()))?;
        }

        if runtime_changes && !parsed_next_runtime.supports_auto_approve() {
            sqlx::query(
                r#"
                UPDATE agent_chat_sessions
                SET autonomy_override = 'auto_edit', updated_at = NOW()
                WHERE org_id = $1 AND agent_id = $2 AND autonomy_override = 'auto_approve'
                "#,
            )
            .bind(org_id.as_str())
            .bind(agent_id.as_str())
            .execute(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
        }

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(true)
    }

    async fn list_decision_cards_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<DecisionCardRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, ticket_id, requested_by,
                title, payload, resolution, inbox_metadata, created_at, resolved_at
            FROM decision_cards
            WHERE org_id = $1
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        rows.iter()
            .map(map_decision_card_record_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn list_pending_comms_approval_cards_for_turn(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: &RoomTurnId,
    ) -> Result<Vec<DecisionCardRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, ticket_id, requested_by,
                title, payload, resolution, inbox_metadata, created_at, resolved_at
            FROM decision_cards
            WHERE org_id = $1
              AND resolution IS NULL
              AND (inbox_metadata->>'comms_approval') = 'true'
              AND (inbox_metadata->>'comms_room_id') = $2
              AND (inbox_metadata->>'comms_turn_id') = $3
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .bind(turn_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        rows.iter()
            .map(map_decision_card_record_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn get_decision_card_record(
        &self,
        org_id: &OrgId,
        card_id: &DecisionCardId,
    ) -> Result<Option<DecisionCardRecord>, OwnerError> {
        let row = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, ticket_id, requested_by,
                title, payload, resolution, inbox_metadata, created_at, resolved_at
            FROM decision_cards
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(card_id.as_str())
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        row.as_ref()
            .map(map_decision_card_record_row)
            .transpose()
            .map_err(map_db_err)
    }

    async fn create_decision_card_with_metadata(
        &self,
        card: &DecisionCard,
        inbox_metadata: &Value,
    ) -> Result<(), OwnerError> {
        let payload = serde_json::to_value(card.kind()).map_err(|_| OwnerError::Internal)?;
        let resolution = card
            .resolution()
            .map(serde_json::to_value)
            .transpose()
            .map_err(|_| OwnerError::Internal)?;
        let resolved_at: Option<DateTime<Utc>> = resolution.as_ref().map(|_| Utc::now());

        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Acquire `products FOR SHARE` first (strict top-down lock order) and reject inserting
        // decision cards under an archived product so concurrent archiving cannot race.
        let Some(product_record) = crate::db::policy::lock_product_for_share_in_tx(
            &mut tx,
            card.org_id(),
            card.product_id(),
        )
        .await
        .map_err(map_db_err)?
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };
        if product_record.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot create decision cards under an archived product",
            ));
        }

        sqlx::query(
            r#"
            INSERT INTO decision_cards (
                id,
                org_id,
                product_id,
                project_id,
                ticket_id,
                requested_by,
                title,
                card_kind,
                payload,
                resolution,
                resolved_at,
                inbox_metadata
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
            "#,
        )
        .bind(card.id().as_str())
        .bind(card.org_id().as_str())
        .bind(card.product_id().as_str())
        .bind(card.project_id().map(ProjectId::as_str))
        .bind(card.ticket_id().map(TicketId::as_str))
        .bind(card.requested_by().map(AgentId::as_str))
        .bind(card.title())
        .bind(card_kind_str(card.kind()))
        .bind(sqlx::types::Json(payload))
        .bind(resolution.map(sqlx::types::Json))
        .bind(resolved_at)
        .bind(sqlx::types::Json(inbox_metadata))
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(())
    }

    async fn resolve_decision_card_atomic(
        &self,
        org_id: &OrgId,
        card_id: &DecisionCardId,
        input: &ResolveDecisionCardInput,
    ) -> Result<ResolveDecisionCardOutcome, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let outcome = resolve_decision_card_in_tx(&mut tx, org_id, card_id, input).await?;
        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(outcome)
    }

    async fn list_artifacts_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ArtifactReference>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, ticket_id, execution_id,
                kind, object_key, content_type, size_bytes, sha256, metadata,
                created_at, expires_at
            FROM artifact_references
            WHERE org_id = $1
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let mut out = Vec::with_capacity(rows.len());
        for row in rows {
            let meta: sqlx::types::Json<Value> =
                row.try_get("metadata").map_err(|e| map_db_err(e.into()))?;
            out.push(ArtifactReference {
                id: row.try_get("id").map_err(|e| map_db_err(e.into()))?,
                org_id: OrgId::new(
                    row.try_get::<String, _>("org_id")
                        .map_err(|e| map_db_err(e.into()))?,
                )
                .map_err(|e| map_db_err(e.into()))?,
                product_id: row
                    .try_get::<Option<String>, _>("product_id")
                    .map_err(|e| map_db_err(e.into()))?
                    .map(ProductId::new)
                    .transpose()
                    .map_err(|e| map_db_err(e.into()))?,
                project_id: row
                    .try_get::<Option<String>, _>("project_id")
                    .map_err(|e| map_db_err(e.into()))?
                    .map(ProjectId::new)
                    .transpose()
                    .map_err(|e| map_db_err(e.into()))?,
                ticket_id: row
                    .try_get::<Option<String>, _>("ticket_id")
                    .map_err(|e| map_db_err(e.into()))?
                    .map(TicketId::new)
                    .transpose()
                    .map_err(|e| map_db_err(e.into()))?,
                execution_id: row
                    .try_get::<Option<String>, _>("execution_id")
                    .map_err(|e| map_db_err(e.into()))?
                    .map(dispatch_core::ExecutionId::new)
                    .transpose()
                    .map_err(|e| map_db_err(e.into()))?,
                kind: row.try_get("kind").map_err(|e| map_db_err(e.into()))?,
                object_key: row
                    .try_get("object_key")
                    .map_err(|e| map_db_err(e.into()))?,
                content_type: row
                    .try_get("content_type")
                    .map_err(|e| map_db_err(e.into()))?,
                size_bytes: row
                    .try_get("size_bytes")
                    .map_err(|e| map_db_err(e.into()))?,
                sha256: dispatch_core::Sha256Digest::parse(
                    row.try_get::<String, _>("sha256")
                        .map_err(|e| map_db_err(e.into()))?,
                )
                .map_err(|e| map_db_err(e.into()))?,
                metadata: meta.0,
                created_at: row
                    .try_get("created_at")
                    .map_err(|e| map_db_err(e.into()))?,
                expires_at: row
                    .try_get("expires_at")
                    .map_err(|e| map_db_err(e.into()))?,
            });
        }
        Ok(out)
    }

    async fn list_project_scopes_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<HashMap<ProjectId, ProjectScope>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT project_id
            FROM project_scopes
            WHERE org_id = $1
            ORDER BY project_id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let mut out = HashMap::with_capacity(rows.len());
        let policy_repo = self.repos.policy();
        for row in rows {
            let project_id = ProjectId::new(
                row.try_get::<String, _>("project_id")
                    .map_err(|e| map_db_err(e.into()))?,
            )
            .map_err(|e| map_db_err(e.into()))?;
            if let Some(scope) = policy_repo
                .get_project_scope(org_id, &project_id)
                .await
                .map_err(map_db_err)?
            {
                out.insert(project_id, scope);
            }
        }
        Ok(out)
    }

    async fn list_project_guardrails_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<HashMap<ProjectId, ProjectGuardrails>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT id, max_active_secs, max_attempts, max_review_rounds
            FROM projects
            WHERE org_id = $1
              AND max_active_secs IS NOT NULL
              AND max_attempts IS NOT NULL
              AND max_review_rounds IS NOT NULL
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let mut out = HashMap::with_capacity(rows.len());
        for row in rows {
            let project_id = ProjectId::new(
                row.try_get::<String, _>("id")
                    .map_err(|e| map_db_err(e.into()))?,
            )
            .map_err(|e| map_db_err(e.into()))?;
            let max_active_secs: i64 = row
                .try_get("max_active_secs")
                .map_err(|e| map_db_err(e.into()))?;
            let max_attempts: i32 = row
                .try_get("max_attempts")
                .map_err(|e| map_db_err(e.into()))?;
            let max_review_rounds: i32 = row
                .try_get("max_review_rounds")
                .map_err(|e| map_db_err(e.into()))?;
            let guardrails =
                ProjectGuardrails::new(max_active_secs, max_attempts, max_review_rounds)
                    .map_err(|e| map_db_err(DbError::from(e)))?;
            out.insert(project_id, guardrails);
        }
        Ok(out)
    }

    async fn create_project_with_scope(
        &self,
        project: &ProjectRecord,
        scope: Option<&ProjectScope>,
        guardrails: Option<ProjectGuardrails>,
    ) -> Result<(), OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Lock top-down (`products` -> `product_policies` -> `projects` -> `project_scopes`) so
        // concurrent product archiving or policy narrowing cannot race with project creation.
        let Some(product_record) = crate::db::policy::lock_product_for_share_in_tx(
            &mut tx,
            &project.org_id,
            &project.product_id,
        )
        .await
        .map_err(map_db_err)?
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };
        if product_record.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot create projects under an archived product",
            ));
        }

        let Some(policy) = crate::db::policy::get_product_policy_in_tx(
            &mut tx,
            Some(&project.org_id),
            &project.product_id,
            true,
        )
        .await
        .map_err(map_db_err)?
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };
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

        sqlx::query(
            r#"
            INSERT INTO projects (
                id,
                org_id,
                product_id,
                title,
                description,
                status,
                active_secs,
                attempts,
                review_rounds,
                max_active_secs,
                max_attempts,
                max_review_rounds,
                created_at,
                updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14)
            "#,
        )
        .bind(project.id.as_str())
        .bind(project.org_id.as_str())
        .bind(project.product_id.as_str())
        .bind(&project.title)
        .bind(&project.description)
        .bind(project.status.as_str())
        .bind(project.usage.active_secs)
        .bind(project.usage.attempts)
        .bind(project.usage.review_rounds)
        .bind(guardrails.map(|g| g.max_active_secs()))
        .bind(guardrails.map(|g| g.max_attempts()))
        .bind(guardrails.map(|g| g.max_review_rounds()))
        .bind(project.created_at)
        .bind(project.updated_at)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        if let Some(project_scope) = scope {
            crate::db::policy::upsert_project_scope_in_tx(&mut tx, project_scope)
                .await
                .map_err(map_db_err)?;
        }

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(())
    }

    async fn set_project_stop(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
        control: &StopControl,
    ) -> Result<u64, OwnerError> {
        self.repos
            .work()
            .set_project_stop(org_id, project_id, control)
            .await
            .map_err(map_db_err)
    }

    async fn clear_project_stop(
        &self,
        org_id: &OrgId,
        project_id: &ProjectId,
    ) -> Result<bool, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let lookup = sqlx::query("SELECT product_id FROM projects WHERE org_id = $1 AND id = $2")
            .bind(org_id.as_str())
            .bind(project_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
        let Some(lookup) = lookup else {
            return Err(OwnerError::NotFound("project not found"));
        };
        let lookup_product_id = ProductId::new(
            lookup
                .try_get::<String, _>("product_id")
                .map_err(|e| map_db_err(e.into()))?,
        )
        .map_err(|e| map_db_err(e.into()))?;

        // Lock parent product FOR SHARE first (top-down: products -> projects -> stop_controls).
        let Some(product_record) =
            crate::db::policy::lock_product_for_share_in_tx(&mut tx, org_id, &lookup_product_id)
                .await
                .map_err(map_db_err)?
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };
        if product_record.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot resume projects under an archived product",
            ));
        }

        let locked_project =
            sqlx::query("SELECT product_id FROM projects WHERE org_id = $1 AND id = $2 FOR SHARE")
                .bind(org_id.as_str())
                .bind(project_id.as_str())
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| map_db_err(e.into()))?;
        let Some(locked_project) = locked_project else {
            return Err(OwnerError::NotFound("project not found"));
        };
        let locked_product_id: String = locked_project
            .try_get("product_id")
            .map_err(|e| map_db_err(e.into()))?;
        if locked_product_id != lookup_product_id.as_str() {
            return Err(OwnerError::Conflict(
                "project product binding changed concurrently",
            ));
        }

        let res = sqlx::query(
            r#"
            DELETE FROM stop_controls
            WHERE org_id = $1 AND scope = 'project' AND project_id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(project_id.as_str())
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(res.rows_affected() > 0)
    }

    async fn list_routines_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<RoutineRecord>, OwnerError> {
        self.repos
            .work()
            .list_routines_for_org(org_id)
            .await
            .map_err(map_db_err)
    }

    async fn get_routine(
        &self,
        org_id: &OrgId,
        routine_id: &str,
    ) -> Result<Option<RoutineRecord>, OwnerError> {
        self.repos
            .work()
            .get_routine(org_id, routine_id)
            .await
            .map_err(map_db_err)
    }

    async fn create_routine(&self, routine: &RoutineRecord) -> Result<(), OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Lock top-down (`products` -> `product_policies` -> `projects` -> `routines`).
        let Some(product_record) = crate::db::policy::lock_product_for_share_in_tx(
            &mut tx,
            &routine.org_id,
            &routine.product_id,
        )
        .await
        .map_err(map_db_err)?
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };
        if product_record.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot create routines under an archived product",
            ));
        }

        let product_exists = sqlx::query(
            "SELECT 1 FROM product_policies WHERE org_id = $1 AND product_id = $2 FOR SHARE",
        )
        .bind(routine.org_id.as_str())
        .bind(routine.product_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        if product_exists.is_none() {
            return Err(OwnerError::NotFound("product not found in organization"));
        }

        if let Some(ref project_id) = routine.project_id {
            let project_row = sqlx::query(
                "SELECT product_id, status FROM projects WHERE org_id = $1 AND id = $2 FOR SHARE",
            )
            .bind(routine.org_id.as_str())
            .bind(project_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            let Some(project_row) = project_row else {
                return Err(OwnerError::NotFound("project not found in organization"));
            };
            let project_product_id: String = project_row
                .try_get("product_id")
                .map_err(|e| map_db_err(e.into()))?;
            if project_product_id != routine.product_id.as_str() {
                return Err(OwnerError::BadRequest(
                    "project does not belong to the specified product",
                ));
            }
            let project_status: String = project_row
                .try_get("status")
                .map_err(|e| map_db_err(e.into()))?;
            if matches!(project_status.as_str(), "completed" | "cancelled") {
                return Err(OwnerError::Conflict(
                    "cannot attach routine to a completed or cancelled project",
                ));
            }
        }

        if let Some(ref agent_id) = routine.assigned_agent_id {
            let agent_exists =
                sqlx::query("SELECT 1 FROM agents WHERE org_id = $1 AND id = $2 FOR SHARE")
                    .bind(routine.org_id.as_str())
                    .bind(agent_id.as_str())
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(|e| map_db_err(e.into()))?;
            if agent_exists.is_none() {
                return Err(OwnerError::BadRequest(
                    "assigned agent does not exist in organization",
                ));
            }
        }

        sqlx::query(
            r#"
            INSERT INTO routines (
                id,
                org_id,
                product_id,
                project_id,
                assigned_agent_id,
                name,
                schedule_cron,
                prompt_template,
                enabled,
                last_run_at,
                next_run_at,
                created_at,
                updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
            "#,
        )
        .bind(&routine.id)
        .bind(routine.org_id.as_str())
        .bind(routine.product_id.as_str())
        .bind(routine.project_id.as_ref().map(ProjectId::as_str))
        .bind(routine.assigned_agent_id.as_ref().map(AgentId::as_str))
        .bind(&routine.name)
        .bind(&routine.schedule_cron)
        .bind(&routine.prompt_template)
        .bind(routine.enabled)
        .bind(routine.last_run_at)
        .bind(routine.next_run_at)
        .bind(routine.created_at)
        .bind(routine.updated_at)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(())
    }

    async fn mutate_routine(
        &self,
        org_id: &OrgId,
        routine_id: &str,
        mutation: &RoutineMutation,
    ) -> Result<bool, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Discover parent product_id without locking, then lock `products FOR SHARE` FIRST
        // to preserve top-down lock order (`products` -> `routines`) and reject updates while
        // the product is archived.
        let product_lookup =
            sqlx::query("SELECT product_id FROM routines WHERE org_id = $1 AND id = $2")
                .bind(org_id.as_str())
                .bind(routine_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| map_db_err(e.into()))?;
        let Some(product_lookup) = product_lookup else {
            return Ok(false);
        };
        let lookup_product_id = ProductId::new(
            product_lookup
                .try_get::<String, _>("product_id")
                .map_err(|e| map_db_err(e.into()))?,
        )
        .map_err(|e| map_db_err(e.into()))?;
        let Some(product_record) =
            crate::db::policy::lock_product_for_share_in_tx(&mut tx, org_id, &lookup_product_id)
                .await
                .map_err(map_db_err)?
        else {
            return Err(OwnerError::NotFound("product not found in organization"));
        };
        if product_record.product.status().is_archived() && !mutation.is_defensive_pause_only() {
            return Err(OwnerError::Conflict(
                "cannot modify routines under an archived product",
            ));
        }

        let existing = sqlx::query(
            r#"
            SELECT product_id, project_id, assigned_agent_id, name, schedule_cron, prompt_template, enabled
            FROM routines
            WHERE org_id = $1 AND id = $2
            FOR UPDATE
            "#,
        )
        .bind(org_id.as_str())
        .bind(routine_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let Some(existing) = existing else {
            return Ok(false);
        };

        let product_id: String = existing
            .try_get("product_id")
            .map_err(|e| map_db_err(e.into()))?;
        if product_id != lookup_product_id.as_str() {
            return Err(OwnerError::Conflict(
                "routine product binding changed concurrently",
            ));
        }
        let current_project_id: Option<String> = existing
            .try_get("project_id")
            .map_err(|e| map_db_err(e.into()))?;
        let current_agent_id: Option<String> = existing
            .try_get("assigned_agent_id")
            .map_err(|e| map_db_err(e.into()))?;
        let current_name: String = existing.try_get("name").map_err(|e| map_db_err(e.into()))?;
        let current_cron: String = existing
            .try_get("schedule_cron")
            .map_err(|e| map_db_err(e.into()))?;
        let current_prompt: String = existing
            .try_get("prompt_template")
            .map_err(|e| map_db_err(e.into()))?;
        let current_enabled: bool = existing
            .try_get("enabled")
            .map_err(|e| map_db_err(e.into()))?;

        if let Some(Some(ref project_id)) = mutation.project_id {
            let project_row = sqlx::query(
                "SELECT product_id, status FROM projects WHERE org_id = $1 AND id = $2 FOR SHARE",
            )
            .bind(org_id.as_str())
            .bind(project_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            let Some(project_row) = project_row else {
                return Err(OwnerError::NotFound("project not found in organization"));
            };
            let project_product_id: String = project_row
                .try_get("product_id")
                .map_err(|e| map_db_err(e.into()))?;
            if project_product_id != product_id {
                return Err(OwnerError::BadRequest(
                    "project does not belong to the routine's product",
                ));
            }
            let project_status: String = project_row
                .try_get("status")
                .map_err(|e| map_db_err(e.into()))?;
            if matches!(project_status.as_str(), "completed" | "cancelled") {
                return Err(OwnerError::Conflict(
                    "cannot attach routine to a completed or cancelled project",
                ));
            }
        }
        if let Some(Some(ref agent_id)) = mutation.assigned_agent_id {
            let agent_exists =
                sqlx::query("SELECT 1 FROM agents WHERE org_id = $1 AND id = $2 FOR SHARE")
                    .bind(org_id.as_str())
                    .bind(agent_id.as_str())
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(|e| map_db_err(e.into()))?;
            if agent_exists.is_none() {
                return Err(OwnerError::BadRequest(
                    "assigned agent does not exist in organization",
                ));
            }
        }

        let next_project: Option<&str> = match &mutation.project_id {
            Some(opt) => opt.as_ref().map(ProjectId::as_str),
            None => current_project_id.as_deref(),
        };
        let next_agent: Option<&str> = match &mutation.assigned_agent_id {
            Some(opt) => opt.as_ref().map(AgentId::as_str),
            None => current_agent_id.as_deref(),
        };
        let next_name = mutation.name.as_deref().unwrap_or(current_name.as_str());
        let next_cron = mutation
            .schedule_cron
            .as_deref()
            .unwrap_or(current_cron.as_str());
        let next_prompt = mutation
            .prompt_template
            .as_deref()
            .unwrap_or(current_prompt.as_str());
        let next_enabled = mutation.enabled.unwrap_or(current_enabled);

        sqlx::query(
            r#"
            UPDATE routines
            SET
                project_id = $3,
                assigned_agent_id = $4,
                name = $5,
                schedule_cron = $6,
                prompt_template = $7,
                enabled = $8,
                updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(routine_id)
        .bind(next_project)
        .bind(next_agent)
        .bind(next_name)
        .bind(next_cron)
        .bind(next_prompt)
        .bind(next_enabled)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(true)
    }

    async fn list_product_auto_merge_repos(
        &self,
        org_id: &OrgId,
    ) -> Result<HashMap<ProductId, Vec<String>>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT product_id, auto_merge_repositories
            FROM product_policies
            WHERE org_id = $1
            ORDER BY product_id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let mut out = HashMap::with_capacity(rows.len());
        for row in rows {
            let product_id = ProductId::new(
                row.try_get::<String, _>("product_id")
                    .map_err(|e| map_db_err(e.into()))?,
            )
            .map_err(|e| map_db_err(e.into()))?;
            let repos: Vec<String> = row
                .try_get("auto_merge_repositories")
                .map_err(|e| map_db_err(e.into()))?;
            out.insert(product_id, repos);
        }
        Ok(out)
    }

    async fn mutate_product_policy(
        &self,
        org_id: &OrgId,
        product_id: &ProductId,
        mutation: &ProductPolicyMutation,
    ) -> Result<Option<(ProductPolicy, Vec<String>)>, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Lock top-down (`products` -> `product_policies` -> `project_scopes`) and reject policy
        // mutations while the product is archived.
        let Some(product_record) =
            crate::db::policy::lock_product_for_share_in_tx(&mut tx, org_id, product_id)
                .await
                .map_err(map_db_err)?
        else {
            return Ok(None);
        };
        if product_record.product.status().is_archived() {
            return Err(OwnerError::Conflict(
                "cannot update policy of an archived product",
            ));
        }

        let Some((existing, existing_auto_merge)) =
            crate::db::policy::get_product_policy_with_auto_merge_for_update_in_tx(
                &mut tx, org_id, product_id,
            )
            .await
            .map_err(map_db_err)?
        else {
            return Ok(None);
        };

        let (updated_policy, next_auto_merge) =
            merge_locked_product_policy(existing, existing_auto_merge, mutation)?;

        crate::db::policy::upsert_product_policy_with_auto_merge_in_tx(
            &mut tx,
            &updated_policy,
            Some(&next_auto_merge),
        )
        .await
        .map_err(map_db_err)?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(Some((updated_policy, next_auto_merge)))
    }

    async fn list_linear_mappings_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<LinearTeamStatusMapping>, OwnerError> {
        let teams = self
            .repos
            .roster()
            .list_teams_for_org(org_id)
            .await
            .map_err(map_db_err)?;
        let repo = self.repos.linear_status_mappings();
        let mut out = Vec::new();
        for team in &teams {
            let mappings = repo
                .list_for_team(org_id, team.id())
                .await
                .map_err(map_db_err)?;
            out.extend(mappings);
        }
        Ok(out)
    }

    async fn replace_linear_mappings_for_team(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        mappings: &[LinearTeamStatusMapping],
    ) -> Result<(), OwnerError> {
        self.repos
            .linear_status_mappings()
            .replace_team_mappings(org_id, team_id, mappings)
            .await
            .map_err(map_db_err)
    }

    async fn list_chat_sessions_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<AgentChatSessionRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                s.id,
                s.org_id,
                s.agent_id,
                s.scope_kind,
                s.product_id,
                s.project_id,
                s.ticket_id,
                s.title,
                s.pinned,
                s.status,
                s.snoozed_until,
                s.last_read_seq,
                s.needs_attention,
                s.repository,
                s.base_ref,
                s.worktree_path,
                s.autonomy_override,
                s.created_at,
                s.updated_at,
                s.last_message_at,
                COALESCE(stats.message_count, 0) AS message_count,
                last_msg.content AS last_message_content,
                COALESCE(ev_stats.latest_event_seq, 0) AS latest_event_seq,
                COALESCE(pending_appr.pending_approval_count, 0) AS pending_approval_count,
                COALESCE(pending_q.pending_question_count, 0) AS pending_question_count
            FROM agent_chat_sessions s
            LEFT JOIN LATERAL (
                SELECT COUNT(*)::BIGINT AS message_count
                FROM agent_chat_messages m
                WHERE m.org_id = s.org_id AND m.session_id = s.id
            ) stats ON TRUE
            LEFT JOIN LATERAL (
                SELECT m.content
                FROM agent_chat_messages m
                WHERE m.org_id = s.org_id AND m.session_id = s.id
                ORDER BY m.seq DESC
                LIMIT 1
            ) last_msg ON TRUE
            LEFT JOIN LATERAL (
                SELECT MAX(e.seq)::BIGINT AS latest_event_seq
                FROM agent_chat_events e
                WHERE e.org_id = s.org_id AND e.session_id = s.id
            ) ev_stats ON TRUE
            LEFT JOIN LATERAL (
                SELECT COUNT(*)::BIGINT AS pending_approval_count
                FROM decision_cards dc
                WHERE dc.org_id = s.org_id
                  AND dc.resolution IS NULL
                  AND dc.inbox_metadata -> 'chat_approval' ->> 'session_id' = s.id
            ) pending_appr ON TRUE
            LEFT JOIN LATERAL (
                SELECT COUNT(*)::BIGINT AS pending_question_count
                FROM agent_questions aq
                WHERE aq.org_id = s.org_id
                  AND aq.status = 'pending'
                  AND aq.chat_session_id = s.id
            ) pending_q ON TRUE
            WHERE s.org_id = $1
            ORDER BY s.pinned DESC, s.last_message_at DESC, s.id DESC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        rows.iter()
            .map(map_chat_session_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn get_chat_session(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<Option<AgentChatSessionRecord>, OwnerError> {
        let row = sqlx::query(
            r#"
            SELECT
                s.id,
                s.org_id,
                s.agent_id,
                s.scope_kind,
                s.product_id,
                s.project_id,
                s.ticket_id,
                s.title,
                s.pinned,
                s.status,
                s.snoozed_until,
                s.last_read_seq,
                s.needs_attention,
                s.repository,
                s.base_ref,
                s.worktree_path,
                s.autonomy_override,
                s.created_at,
                s.updated_at,
                s.last_message_at,
                COALESCE(stats.message_count, 0) AS message_count,
                last_msg.content AS last_message_content,
                COALESCE(ev_stats.latest_event_seq, 0) AS latest_event_seq,
                COALESCE(pending_appr.pending_approval_count, 0) AS pending_approval_count,
                COALESCE(pending_q.pending_question_count, 0) AS pending_question_count
            FROM agent_chat_sessions s
            LEFT JOIN LATERAL (
                SELECT COUNT(*)::BIGINT AS message_count
                FROM agent_chat_messages m
                WHERE m.org_id = s.org_id AND m.session_id = s.id
            ) stats ON TRUE
            LEFT JOIN LATERAL (
                SELECT m.content
                FROM agent_chat_messages m
                WHERE m.org_id = s.org_id AND m.session_id = s.id
                ORDER BY m.seq DESC
                LIMIT 1
            ) last_msg ON TRUE
            LEFT JOIN LATERAL (
                SELECT MAX(e.seq)::BIGINT AS latest_event_seq
                FROM agent_chat_events e
                WHERE e.org_id = s.org_id AND e.session_id = s.id
            ) ev_stats ON TRUE
            LEFT JOIN LATERAL (
                SELECT COUNT(*)::BIGINT AS pending_approval_count
                FROM decision_cards dc
                WHERE dc.org_id = s.org_id
                  AND dc.resolution IS NULL
                  AND dc.inbox_metadata -> 'chat_approval' ->> 'session_id' = s.id
            ) pending_appr ON TRUE
            LEFT JOIN LATERAL (
                SELECT COUNT(*)::BIGINT AS pending_question_count
                FROM agent_questions aq
                WHERE aq.org_id = s.org_id
                  AND aq.status = 'pending'
                  AND aq.chat_session_id = s.id
            ) pending_q ON TRUE
            WHERE s.org_id = $1 AND s.id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        row.as_ref()
            .map(map_chat_session_row)
            .transpose()
            .map_err(map_db_err)
    }

    async fn list_chat_messages_for_session(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<Vec<AgentChatMessageRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT id, org_id, session_id, seq, role, content, model, status, created_at
            FROM agent_chat_messages
            WHERE org_id = $1 AND session_id = $2
            ORDER BY seq ASC
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        rows.iter()
            .map(map_chat_message_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn list_chat_messages_page(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        limit: usize,
        before_seq: Option<i64>,
    ) -> Result<(Vec<AgentChatMessageRecord>, bool), OwnerError> {
        let fetch_limit = i64::try_from(limit.saturating_add(1)).unwrap_or(201);
        let rows = sqlx::query(
            r#"
            SELECT id, org_id, session_id, seq, role, content, model, status, created_at
            FROM agent_chat_messages
            WHERE org_id = $1
              AND session_id = $2
              AND ($3::bigint IS NULL OR seq < $3)
            ORDER BY seq DESC
            LIMIT $4
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .bind(before_seq)
        .bind(fetch_limit)
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let mut messages = rows
            .iter()
            .map(map_chat_message_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)?;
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

        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Strict top-down lock order: `products` -> `product_policies` -> `projects` -> `tickets` -> `agents`.
        if let Some(ref product_id) = input.product_id {
            let Some(product_rec) =
                crate::db::policy::lock_product_for_share_in_tx(&mut tx, &input.org_id, product_id)
                    .await
                    .map_err(map_db_err)?
            else {
                return Err(OwnerError::NotFound("product not found in organization"));
            };
            if product_rec.product.status().is_archived() {
                return Err(OwnerError::Conflict(
                    "cannot create chat session under an archived product",
                ));
            }
            if let Some(ref repo) = parsed_repo {
                let policy_row = sqlx::query(
                    "SELECT allowed_repositories FROM product_policies WHERE org_id = $1 AND product_id = $2 FOR SHARE",
                )
                .bind(input.org_id.as_str())
                .bind(product_id.as_str())
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| map_db_err(e.into()))?;
                let Some(policy_row) = policy_row else {
                    return Err(OwnerError::Forbidden(
                        "repository is not permitted because no product policy is configured",
                    ));
                };
                let allowed_repos: Vec<String> = policy_row
                    .try_get("allowed_repositories")
                    .map_err(|e| map_db_err(e.into()))?;
                if !allowed_repos
                    .iter()
                    .any(|r| r.eq_ignore_ascii_case(repo.as_str()))
                {
                    return Err(OwnerError::Forbidden(
                        "repository is not permitted by product policy",
                    ));
                }
            }
        }

        if let Some(ref project_id) = input.project_id {
            let project_row = sqlx::query(
                "SELECT product_id FROM projects WHERE org_id = $1 AND id = $2 FOR SHARE",
            )
            .bind(input.org_id.as_str())
            .bind(project_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            let Some(project_row) = project_row else {
                return Err(OwnerError::NotFound("project not found in organization"));
            };
            let proj_product_id: String = project_row
                .try_get("product_id")
                .map_err(|e| map_db_err(e.into()))?;
            if input.product_id.as_ref().map(ProductId::as_str) != Some(proj_product_id.as_str()) {
                return Err(OwnerError::Conflict(
                    "project does not belong to the specified product",
                ));
            }
            if let Some(ref repo) = parsed_repo {
                let scope_row = sqlx::query(
                    "SELECT allowed_repositories FROM project_scopes WHERE org_id = $1 AND project_id = $2 FOR SHARE",
                )
                .bind(input.org_id.as_str())
                .bind(project_id.as_str())
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| map_db_err(e.into()))?;
                if let Some(scope_row) = scope_row {
                    let allowed_repos: Vec<String> = scope_row
                        .try_get("allowed_repositories")
                        .map_err(|e| map_db_err(e.into()))?;
                    if !allowed_repos
                        .iter()
                        .any(|r| r.eq_ignore_ascii_case(repo.as_str()))
                    {
                        return Err(OwnerError::Forbidden(
                            "repository is not permitted by project scope",
                        ));
                    }
                }
            }
        }

        if let Some(ref ticket_id) = input.ticket_id {
            let ticket_row = sqlx::query(
                "SELECT product_id, project_id FROM tickets WHERE org_id = $1 AND id = $2 FOR SHARE",
            )
            .bind(input.org_id.as_str())
            .bind(ticket_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            let Some(ticket_row) = ticket_row else {
                return Err(OwnerError::NotFound("ticket not found in organization"));
            };
            let tkt_product_id: String = ticket_row
                .try_get("product_id")
                .map_err(|e| map_db_err(e.into()))?;
            let tkt_project_id: String = ticket_row
                .try_get("project_id")
                .map_err(|e| map_db_err(e.into()))?;
            if input.product_id.as_ref().map(ProductId::as_str) != Some(tkt_product_id.as_str())
                || input.project_id.as_ref().map(ProjectId::as_str) != Some(tkt_project_id.as_str())
            {
                return Err(OwnerError::Conflict(
                    "ticket does not belong to the specified product and project",
                ));
            }
        }

        // Validate target agent exists in org_id, is not disabled, and permits any autonomy override.
        let agent_row = sqlx::query(
            "SELECT status, runtime_kind, chat_autonomy_mode FROM agents WHERE org_id = $1 AND id = $2 FOR SHARE",
        )
        .bind(input.org_id.as_str())
        .bind(input.agent_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        let Some(agent_row) = agent_row else {
            return Err(OwnerError::NotFound("agent not found in organization"));
        };
        let agent_status_raw: String = agent_row
            .try_get("status")
            .map_err(|e| map_db_err(e.into()))?;
        let agent_status = agent_status_from_str(&agent_status_raw).map_err(map_db_err)?;
        if agent_status == AgentStatus::Disabled {
            return Err(OwnerError::Conflict(
                "cannot create chat session with a disabled agent",
            ));
        }
        let agent_runtime_raw: String = agent_row
            .try_get("runtime_kind")
            .map_err(|e| map_db_err(e.into()))?;
        let agent_runtime = runtime_kind_from_str(&agent_runtime_raw).map_err(map_db_err)?;
        let agent_autonomy: ChatAutonomyMode = agent_row
            .try_get::<String, _>("chat_autonomy_mode")
            .map_err(|e| map_db_err(e.into()))?
            .parse()
            .map_err(|e: dispatch_core::ChatError| {
                map_db_err(DbError::InvalidData(e.to_string()))
            })?;
        if let Some(requested_override) = input.autonomy_override {
            super::validate_runtime_chat_autonomy(agent_runtime, requested_override)?;
            validate_session_autonomy_override(agent_autonomy, requested_override).map_err(
                |_| {
                    OwnerError::Forbidden(
                        "chat session autonomy_override cannot exceed the agent's chat_autonomy_mode",
                    )
                },
            )?;
        }

        let repo_str = parsed_repo.as_ref().map(|r| r.as_str().to_string());
        let now = Utc::now();
        sqlx::query(
            r#"
            INSERT INTO agent_chat_sessions (
                id,
                org_id,
                agent_id,
                scope_kind,
                product_id,
                project_id,
                ticket_id,
                title,
                pinned,
                status,
                repository,
                base_ref,
                autonomy_override,
                created_at,
                updated_at,
                last_message_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, 'active', $10, $11, $12, $13, $13, $13)
            "#,
        )
        .bind(input.id.as_str())
        .bind(input.org_id.as_str())
        .bind(input.agent_id.as_str())
        .bind(input.scope_kind.as_str())
        .bind(input.product_id.as_ref().map(ProductId::as_str))
        .bind(input.project_id.as_ref().map(ProjectId::as_str))
        .bind(input.ticket_id.as_ref().map(TicketId::as_str))
        .bind(&title)
        .bind(input.pinned)
        .bind(repo_str.as_deref())
        .bind(validated_base_ref.as_deref())
        .bind(input.autonomy_override.map(ChatAutonomyMode::as_str))
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;

        Ok(AgentChatSessionRecord {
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
            repository: repo_str,
            base_ref: validated_base_ref,
            worktree_path: None,
            autonomy_override: input.autonomy_override,
            message_count: 0,
            last_message_preview: None,
            created_at: now,
            updated_at: now,
            last_message_at: now,
        })
    }

    async fn mutate_chat_session(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        mutation: &ChatSessionMutation,
    ) -> Result<Option<AgentChatSessionRecord>, OwnerError> {
        let next_title_input = match mutation.title.as_deref() {
            Some(raw) => Some(
                validate_chat_session_title(raw)
                    .map_err(|_| OwnerError::BadRequest("invalid chat session title"))?,
            ),
            None => None,
        };

        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Discover parent product_id and agent_id without locking, then acquire locks in strict
        // canonical order (`products FOR SHARE` -> `agents FOR SHARE` -> `agent_chat_sessions FOR UPDATE`)
        // to eliminate AB-BA deadlocks with `mutate_agent_config`.
        let lookup = sqlx::query(
            "SELECT product_id, agent_id FROM agent_chat_sessions WHERE org_id = $1 AND id = $2",
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        let Some(lookup) = lookup else {
            return Ok(None);
        };
        let lookup_product_id: Option<ProductId> = lookup
            .try_get::<Option<String>, _>("product_id")
            .map_err(|e| map_db_err(e.into()))?
            .map(ProductId::new)
            .transpose()
            .map_err(|e| map_db_err(e.into()))?;
        let lookup_agent_id: String = lookup
            .try_get("agent_id")
            .map_err(|e| map_db_err(e.into()))?;

        if let Some(ref pid) = lookup_product_id {
            let Some(product_rec) =
                crate::db::policy::lock_product_for_share_in_tx(&mut tx, org_id, pid)
                    .await
                    .map_err(map_db_err)?
            else {
                return Err(OwnerError::NotFound("product not found in organization"));
            };
            if product_rec.product.status().is_archived() && !mutation.is_defensive_archive_only() {
                return Err(OwnerError::Conflict(
                    "cannot modify chat sessions under an archived product except to archive them",
                ));
            }
        }

        let agent_autonomy_check = if mutation.autonomy_override.is_some_and(|ov| ov.is_some()) {
            let agent_row = sqlx::query(
                "SELECT runtime_kind, chat_autonomy_mode FROM agents WHERE org_id = $1 AND id = $2 FOR SHARE",
            )
            .bind(org_id.as_str())
            .bind(&lookup_agent_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            let Some(agent_row) = agent_row else {
                return Err(OwnerError::NotFound("agent not found in organization"));
            };
            let agent_runtime_raw: String = agent_row
                .try_get("runtime_kind")
                .map_err(|e| map_db_err(e.into()))?;
            let agent_runtime = runtime_kind_from_str(&agent_runtime_raw).map_err(map_db_err)?;
            let agent_autonomy: ChatAutonomyMode = agent_row
                .try_get::<String, _>("chat_autonomy_mode")
                .map_err(|e| map_db_err(e.into()))?
                .parse()
                .map_err(|e: dispatch_core::ChatError| {
                    map_db_err(DbError::InvalidData(e.to_string()))
                })?;
            Some((agent_runtime, agent_autonomy))
        } else {
            None
        };

        let existing = sqlx::query(
            r#"
            SELECT agent_id, product_id, title, pinned, status, snoozed_until, needs_attention, autonomy_override
            FROM agent_chat_sessions
            WHERE org_id = $1 AND id = $2
            FOR UPDATE
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        let Some(existing) = existing else {
            return Ok(None);
        };

        let locked_product_id: Option<String> = existing
            .try_get("product_id")
            .map_err(|e| map_db_err(e.into()))?;
        if locked_product_id.as_deref() != lookup_product_id.as_ref().map(ProductId::as_str) {
            return Err(OwnerError::Conflict(
                "chat session product binding changed concurrently",
            ));
        }

        let agent_id_raw: String = existing
            .try_get("agent_id")
            .map_err(|e| map_db_err(e.into()))?;
        if agent_id_raw != lookup_agent_id {
            return Err(OwnerError::Conflict(
                "chat session agent binding changed concurrently",
            ));
        }
        if let (Some(Some(requested_override)), Some((agent_runtime, agent_autonomy))) =
            (mutation.autonomy_override, agent_autonomy_check)
        {
            super::validate_runtime_chat_autonomy(agent_runtime, requested_override)?;
            validate_session_autonomy_override(agent_autonomy, requested_override).map_err(
                |_| {
                    OwnerError::Forbidden(
                        "chat session autonomy_override cannot exceed the agent's chat_autonomy_mode",
                    )
                },
            )?;
        }

        let current_title: String = existing
            .try_get("title")
            .map_err(|e| map_db_err(e.into()))?;
        let current_pinned: bool = existing
            .try_get("pinned")
            .map_err(|e| map_db_err(e.into()))?;
        let current_status_raw: String = existing
            .try_get("status")
            .map_err(|e| map_db_err(e.into()))?;
        let current_status: ChatSessionStatus =
            current_status_raw
                .parse()
                .map_err(|e: dispatch_core::ChatError| {
                    map_db_err(DbError::InvalidData(e.to_string()))
                })?;
        let current_snoozed_until: Option<DateTime<Utc>> = existing
            .try_get("snoozed_until")
            .map_err(|e| map_db_err(e.into()))?;
        let current_needs_attention: bool = existing
            .try_get("needs_attention")
            .map_err(|e| map_db_err(e.into()))?;
        let current_autonomy_override: Option<String> = existing
            .try_get("autonomy_override")
            .map_err(|e| map_db_err(e.into()))?;

        let final_title = next_title_input.unwrap_or(current_title);
        let final_pinned = mutation.pinned.unwrap_or(current_pinned);
        let final_status = mutation.status.unwrap_or(current_status);
        let final_snoozed_until = match mutation.snoozed_until {
            Some(v) => v,
            None => current_snoozed_until,
        };
        let final_needs_attention = mutation.needs_attention.unwrap_or(current_needs_attention);
        let final_autonomy_override: Option<String> = match mutation.autonomy_override {
            Some(opt) => opt.map(|m| m.as_str().to_string()),
            None => current_autonomy_override,
        };
        let now = Utc::now();

        sqlx::query(
            r#"
            UPDATE agent_chat_sessions
            SET title = $3,
                pinned = $4,
                status = $5,
                snoozed_until = $6,
                needs_attention = $7,
                autonomy_override = $8,
                updated_at = $9
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .bind(&final_title)
        .bind(final_pinned)
        .bind(final_status.as_str())
        .bind(final_snoozed_until)
        .bind(final_needs_attention)
        .bind(final_autonomy_override.as_deref())
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        let updated = fetch_chat_session_in_tx(&mut tx, org_id, session_id)
            .await
            .map_err(map_db_err)?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(updated)
    }

    async fn append_owner_chat_message(
        &self,
        input: &AppendChatMessageInput,
    ) -> Result<(AgentChatSessionRecord, AgentChatMessageRecord), OwnerError> {
        let content = validate_chat_message_content(&input.content)
            .map_err(|_| OwnerError::BadRequest("invalid chat message content"))?;

        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Discover parent product_id and agent_id without locking, then acquire locks in strict
        // canonical order (`products FOR SHARE` -> `agents FOR SHARE` -> `agent_chat_sessions FOR UPDATE`).
        let lookup = sqlx::query(
            "SELECT product_id, agent_id FROM agent_chat_sessions WHERE org_id = $1 AND id = $2",
        )
        .bind(input.org_id.as_str())
        .bind(input.session_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        let Some(lookup) = lookup else {
            return Err(OwnerError::NotFound("chat session not found"));
        };
        let lookup_product_id: Option<ProductId> = lookup
            .try_get::<Option<String>, _>("product_id")
            .map_err(|e| map_db_err(e.into()))?
            .map(ProductId::new)
            .transpose()
            .map_err(|e| map_db_err(e.into()))?;
        let lookup_agent_id: String = lookup
            .try_get("agent_id")
            .map_err(|e| map_db_err(e.into()))?;

        if let Some(ref pid) = lookup_product_id {
            let Some(product_rec) =
                crate::db::policy::lock_product_for_share_in_tx(&mut tx, &input.org_id, pid)
                    .await
                    .map_err(map_db_err)?
            else {
                return Err(OwnerError::NotFound("product not found in organization"));
            };
            if product_rec.product.status().is_archived() {
                return Err(OwnerError::Conflict(
                    "cannot post messages to a chat session under an archived product",
                ));
            }
        }

        let agent_row =
            sqlx::query("SELECT status FROM agents WHERE org_id = $1 AND id = $2 FOR SHARE")
                .bind(input.org_id.as_str())
                .bind(&lookup_agent_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| map_db_err(e.into()))?;

        let session_row = sqlx::query(
            r#"
            SELECT agent_id, product_id, status
            FROM agent_chat_sessions
            WHERE org_id = $1 AND id = $2
            FOR UPDATE
            "#,
        )
        .bind(input.org_id.as_str())
        .bind(input.session_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        let Some(session_row) = session_row else {
            return Err(OwnerError::NotFound("chat session not found"));
        };

        let locked_product_id: Option<String> = session_row
            .try_get("product_id")
            .map_err(|e| map_db_err(e.into()))?;
        if locked_product_id.as_deref() != lookup_product_id.as_ref().map(ProductId::as_str) {
            return Err(OwnerError::Conflict(
                "chat session product binding changed concurrently",
            ));
        }

        let status_raw: String = session_row
            .try_get("status")
            .map_err(|e| map_db_err(e.into()))?;
        let status: ChatSessionStatus =
            status_raw.parse().map_err(|e: dispatch_core::ChatError| {
                map_db_err(DbError::InvalidData(e.to_string()))
            })?;
        if status.is_archived() {
            return Err(OwnerError::Conflict(
                "cannot post messages to an archived chat session",
            ));
        }

        let agent_id_raw: String = session_row
            .try_get("agent_id")
            .map_err(|e| map_db_err(e.into()))?;
        if agent_id_raw != lookup_agent_id {
            return Err(OwnerError::Conflict(
                "chat session agent binding changed concurrently",
            ));
        }
        let Some(agent_row) = agent_row else {
            return Err(OwnerError::NotFound("agent not found in organization"));
        };
        let agent_status_raw: String = agent_row
            .try_get("status")
            .map_err(|e| map_db_err(e.into()))?;
        let agent_status = agent_status_from_str(&agent_status_raw).map_err(map_db_err)?;
        if agent_status == AgentStatus::Disabled {
            return Err(OwnerError::Conflict(
                "cannot post messages to a disabled agent",
            ));
        }

        let (updated_session, message) =
            insert_chat_message_in_locked_tx(&mut tx, input, &content).await?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok((updated_session, message))
    }

    async fn append_agent_chat_reply(
        &self,
        input: &AppendChatMessageInput,
    ) -> Result<(AgentChatSessionRecord, AgentChatMessageRecord), OwnerError> {
        let content = validate_chat_message_content(&input.content)
            .map_err(|_| OwnerError::BadRequest("invalid chat message content"))?;

        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Lock the session row exclusively to serialize sequence allocation.
        let exists = sqlx::query(
            "SELECT id FROM agent_chat_sessions WHERE org_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(input.org_id.as_str())
        .bind(input.session_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        if exists.is_none() {
            return Err(OwnerError::NotFound("chat session not found"));
        }

        let (updated_session, message) =
            insert_chat_message_in_locked_tx(&mut tx, input, &content).await?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok((updated_session, message))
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

        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Strict canonical lock order: `products FOR SHARE` -> `agents FOR SHARE`
        // -> `agent_chat_sessions FOR UPDATE` -> `agent_chat_messages`/`agent_chat_turns`.
        let lookup = sqlx::query(
            "SELECT product_id, agent_id FROM agent_chat_sessions WHERE org_id = $1 AND id = $2",
        )
        .bind(input.org_id.as_str())
        .bind(input.session_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        let Some(lookup) = lookup else {
            return Err(OwnerError::NotFound("chat session not found"));
        };
        let lookup_product_id: Option<ProductId> = lookup
            .try_get::<Option<String>, _>("product_id")
            .map_err(|e| map_db_err(e.into()))?
            .map(ProductId::new)
            .transpose()
            .map_err(|e| map_db_err(e.into()))?;
        let lookup_agent_id: String = lookup
            .try_get("agent_id")
            .map_err(|e| map_db_err(e.into()))?;

        if let Some(ref pid) = lookup_product_id {
            let Some(product_rec) =
                crate::db::policy::lock_product_for_share_in_tx(&mut tx, &input.org_id, pid)
                    .await
                    .map_err(map_db_err)?
            else {
                return Err(OwnerError::NotFound("product not found in organization"));
            };
            if product_rec.product.status().is_archived() {
                return Err(OwnerError::Conflict(
                    "cannot post turns to a chat session under an archived product",
                ));
            }
        }

        let agent_row =
            sqlx::query("SELECT status FROM agents WHERE org_id = $1 AND id = $2 FOR SHARE")
                .bind(input.org_id.as_str())
                .bind(&lookup_agent_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| map_db_err(e.into()))?;

        let session_row = sqlx::query(
            r#"
            SELECT agent_id, product_id, status
            FROM agent_chat_sessions
            WHERE org_id = $1 AND id = $2
            FOR UPDATE
            "#,
        )
        .bind(input.org_id.as_str())
        .bind(input.session_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        let Some(session_row) = session_row else {
            return Err(OwnerError::NotFound("chat session not found"));
        };

        let locked_product_id: Option<String> = session_row
            .try_get("product_id")
            .map_err(|e| map_db_err(e.into()))?;
        if locked_product_id.as_deref() != lookup_product_id.as_ref().map(ProductId::as_str) {
            return Err(OwnerError::Conflict(
                "chat session product binding changed concurrently",
            ));
        }

        let status_raw: String = session_row
            .try_get("status")
            .map_err(|e| map_db_err(e.into()))?;
        let status: ChatSessionStatus =
            status_raw.parse().map_err(|e: dispatch_core::ChatError| {
                map_db_err(DbError::InvalidData(e.to_string()))
            })?;
        if status.is_archived() {
            return Err(OwnerError::Conflict(
                "cannot post turns to an archived chat session",
            ));
        }

        let agent_id_raw: String = session_row
            .try_get("agent_id")
            .map_err(|e| map_db_err(e.into()))?;
        if agent_id_raw != lookup_agent_id {
            return Err(OwnerError::Conflict(
                "chat session agent binding changed concurrently",
            ));
        }
        let Some(agent_row) = agent_row else {
            return Err(OwnerError::NotFound("agent not found in organization"));
        };
        let agent_status_raw: String = agent_row
            .try_get("status")
            .map_err(|e| map_db_err(e.into()))?;
        let agent_status = agent_status_from_str(&agent_status_raw).map_err(map_db_err)?;
        if agent_status == AgentStatus::Disabled {
            return Err(OwnerError::Conflict(
                "cannot post turns to a disabled agent",
            ));
        }

        let msg_input = AppendChatMessageInput {
            id: input.owner_message_id.clone(),
            org_id: input.org_id.clone(),
            session_id: input.session_id.clone(),
            role: ChatMessageRole::Owner,
            content: content.clone(),
            model: None,
            status: ChatMessageStatus::Completed,
        };
        let (_, owner_msg) =
            insert_chat_message_in_locked_tx(&mut tx, &msg_input, &content).await?;

        let seq_row = sqlx::query(
            r#"
            SELECT COALESCE(MAX(turn_seq), 0) + 1 AS next_turn_seq
            FROM agent_chat_turns
            WHERE org_id = $1 AND session_id = $2
            "#,
        )
        .bind(input.org_id.as_str())
        .bind(input.session_id.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        let turn_seq: i64 = seq_row
            .try_get("next_turn_seq")
            .map_err(|e| map_db_err(e.into()))?;

        let now = Utc::now();
        let started_at = matches!(
            input.initial_status,
            ChatTurnStatus::Running | ChatTurnStatus::Completed
        )
        .then_some(now);
        let completed_at = input.initial_status.is_terminal().then_some(now);

        sqlx::query(
            r#"
            INSERT INTO agent_chat_turns (
                id,
                org_id,
                session_id,
                turn_seq,
                mode,
                status,
                owner_message_id,
                created_at,
                started_at,
                completed_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10)
            "#,
        )
        .bind(input.turn_id.as_str())
        .bind(input.org_id.as_str())
        .bind(input.session_id.as_str())
        .bind(turn_seq)
        .bind(input.mode.as_str())
        .bind(input.initial_status.as_str())
        .bind(input.owner_message_id.as_str())
        .bind(now)
        .bind(started_at)
        .bind(completed_at)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        let updated_session = fetch_chat_session_in_tx(&mut tx, &input.org_id, &input.session_id)
            .await
            .map_err(map_db_err)?
            .ok_or(OwnerError::NotFound("chat session not found"))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;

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
        Ok((updated_session, owner_msg, turn))
    }

    async fn list_chat_turns_for_session(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<Vec<AgentChatTurnRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, session_id, turn_seq, mode, status,
                owner_message_id, agent_message_id, checkpoint_ref, error_summary,
                created_at, started_at, completed_at, leased_until, claim_generation, interrupt_requested_at, interrupt_reason
            FROM agent_chat_turns
            WHERE org_id = $1 AND session_id = $2
            ORDER BY turn_seq ASC
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        rows.iter()
            .map(map_chat_turn_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn list_chat_turns_page(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        limit: usize,
        before_turn_seq: Option<i64>,
    ) -> Result<(Vec<AgentChatTurnRecord>, bool), OwnerError> {
        let fetch_limit = i64::try_from(limit.saturating_add(1)).unwrap_or(201);
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, session_id, turn_seq, mode, status,
                owner_message_id, agent_message_id, checkpoint_ref, error_summary,
                created_at, started_at, completed_at, leased_until, claim_generation, interrupt_requested_at, interrupt_reason
            FROM agent_chat_turns
            WHERE org_id = $1
              AND session_id = $2
              AND ($3::bigint IS NULL OR turn_seq < $3)
            ORDER BY turn_seq DESC
            LIMIT $4
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .bind(before_turn_seq)
        .bind(fetch_limit)
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let mut turns = rows
            .iter()
            .map(map_chat_turn_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)?;
        let has_more = turns.len() > limit;
        turns.truncate(limit);
        turns.reverse();
        Ok((turns, has_more))
    }

    async fn list_active_chat_turns(&self) -> Result<Vec<AgentChatTurnRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, session_id, turn_seq, mode, status,
                owner_message_id, agent_message_id, checkpoint_ref, error_summary,
                created_at, started_at, completed_at, leased_until, claim_generation, interrupt_requested_at, interrupt_reason
            FROM agent_chat_turns
            WHERE status IN ('running', 'queued')
            ORDER BY org_id ASC, session_id ASC, turn_seq ASC
            "#,
        )
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        rows.iter()
            .map(map_chat_turn_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn list_active_chat_turns_with_context_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ActiveChatTurnContext>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                t.id, t.org_id, t.session_id, t.turn_seq, t.mode, t.status,
                t.owner_message_id, t.agent_message_id, t.checkpoint_ref, t.error_summary,
                t.created_at, t.started_at, t.completed_at, t.leased_until, t.claim_generation, t.interrupt_requested_at, t.interrupt_reason,
                s.agent_id AS session_agent_id,
                s.title AS session_title,
                s.project_id AS session_project_id,
                s.ticket_id AS session_ticket_id
            FROM agent_chat_turns t
            INNER JOIN agent_chat_sessions s
                ON s.org_id = t.org_id AND s.id = t.session_id
            WHERE t.org_id = $1
              AND (t.status = 'running' OR (t.status = 'queued' AND s.status = 'active'))
            ORDER BY t.session_id ASC, t.turn_seq ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        rows.iter()
            .map(|row| -> Result<ActiveChatTurnContext, DbError> {
                let turn = map_chat_turn_row(row)?;
                let agent_id = AgentId::new(row.try_get::<String, _>("session_agent_id")?)?;
                let session_title: String = row.try_get("session_title")?;
                let project_id = row
                    .try_get::<Option<String>, _>("session_project_id")?
                    .map(ProjectId::new)
                    .transpose()?;
                let ticket_id = row
                    .try_get::<Option<String>, _>("session_ticket_id")?
                    .map(TicketId::new)
                    .transpose()?;
                Ok(ActiveChatTurnContext {
                    turn,
                    agent_id,
                    session_title,
                    project_id,
                    ticket_id,
                })
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn get_chat_turn(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
    ) -> Result<Option<AgentChatTurnRecord>, OwnerError> {
        let row = sqlx::query(
            r#"
            SELECT
                id, org_id, session_id, turn_seq, mode, status,
                owner_message_id, agent_message_id, checkpoint_ref, error_summary,
                created_at, started_at, completed_at, leased_until, claim_generation, interrupt_requested_at, interrupt_reason
            FROM agent_chat_turns
            WHERE org_id = $1 AND session_id = $2 AND id = $3
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .bind(turn_id.as_str())
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        row.as_ref()
            .map(map_chat_turn_row)
            .transpose()
            .map_err(map_db_err)
    }

    async fn claim_next_queued_chat_turn(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<ClaimNextChatTurnResult, OwnerError> {
        self.ensure_lease_session().await?;
        let lease_owner = self.lease_owner;
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Read immutable `product_id` and `agent_id` before locking so we strictly preserve
        // canonical lock order: `products FOR SHARE` -> `agents FOR SHARE`
        // -> `agent_chat_sessions FOR UPDATE` -> `agent_chat_turns FOR UPDATE`.
        let pre_row = sqlx::query(
            "SELECT product_id, agent_id FROM agent_chat_sessions WHERE org_id = $1 AND id = $2",
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        let Some(pre_row) = pre_row else {
            return Ok(ClaimNextChatTurnResult::default());
        };
        let pre_product_id: Option<String> = pre_row
            .try_get("product_id")
            .map_err(|e| map_db_err(e.into()))?;
        let pre_agent_id: String = pre_row
            .try_get("agent_id")
            .map_err(|e| map_db_err(e.into()))?;

        let mut blocked_reason: Option<&'static str> = None;
        if let Some(ref raw_pid) = pre_product_id {
            let pid = ProductId::new(raw_pid.clone()).map_err(|e| map_db_err(e.into()))?;
            let product_rec =
                crate::db::policy::lock_product_for_share_in_tx(&mut tx, org_id, &pid)
                    .await
                    .map_err(map_db_err)?;
            match product_rec {
                Some(rec) if rec.product.status().is_archived() => {
                    blocked_reason = Some("cannot execute queued turn under an archived product");
                }
                None => {
                    blocked_reason = Some("cannot execute queued turn: product no longer exists");
                }
                Some(_) => {}
            }
        }

        let agent_row = if blocked_reason.is_none() {
            sqlx::query("SELECT status FROM agents WHERE org_id = $1 AND id = $2 FOR SHARE")
                .bind(org_id.as_str())
                .bind(&pre_agent_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| map_db_err(e.into()))?
        } else {
            None
        };

        let session_row = sqlx::query(
            "SELECT status, agent_id FROM agent_chat_sessions WHERE org_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        let Some(session_row) = session_row else {
            return Ok(ClaimNextChatTurnResult::default());
        };
        let status_str: String = session_row
            .try_get("status")
            .map_err(|e| map_db_err(e.into()))?;
        let agent_id_str: String = session_row
            .try_get("agent_id")
            .map_err(|e| map_db_err(e.into()))?;
        if agent_id_str != pre_agent_id {
            return Err(OwnerError::Conflict(
                "chat session agent binding changed concurrently",
            ));
        }
        if blocked_reason.is_none() && status_str != "active" {
            blocked_reason = Some("cannot execute queued turn on an archived chat session");
        }

        if blocked_reason.is_none() {
            match agent_row {
                Some(row) => {
                    let agent_status: String =
                        row.try_get("status").map_err(|e| map_db_err(e.into()))?;
                    if agent_status == "disabled" {
                        blocked_reason = Some("cannot execute queued turn with a disabled agent");
                    }
                }
                None => {
                    blocked_reason = Some("cannot execute queued turn: agent no longer exists");
                }
            }
        }

        if let Some(reason) = blocked_reason {
            let now = Utc::now();
            let cancelled_rows = sqlx::query(
                r#"
                UPDATE agent_chat_turns
                SET status = 'interrupted',
                    error_summary = COALESCE(error_summary, $3),
                    completed_at = COALESCE(completed_at, $4)
                WHERE org_id = $1 AND session_id = $2 AND status = 'queued'
                RETURNING
                    id, org_id, session_id, turn_seq, mode, status,
                    owner_message_id, agent_message_id, checkpoint_ref, error_summary,
                    created_at, started_at, completed_at, leased_until, claim_generation, interrupt_requested_at, interrupt_reason
                "#,
            )
            .bind(org_id.as_str())
            .bind(session_id.as_str())
            .bind(reason)
            .bind(now)
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;
            let mut interrupted: Vec<AgentChatTurnRecord> = cancelled_rows
                .iter()
                .map(map_chat_turn_row)
                .collect::<Result<Vec<_>, _>>()
                .map_err(map_db_err)?;
            interrupted.sort_by_key(|t| t.turn_seq);
            let mut committed = Vec::with_capacity(interrupted.len());
            for turn in interrupted {
                let event =
                    insert_chat_event_in_locked_tx(&mut tx, &terminal_chat_event(&turn, None))
                        .await?;
                committed.push((turn, event));
            }
            tx.commit().await.map_err(|e| map_db_err(e.into()))?;
            return Ok(ClaimNextChatTurnResult {
                claimed: None,
                interrupted: committed,
            });
        }

        let running = sqlx::query(
            "SELECT 1 FROM agent_chat_turns WHERE org_id = $1 AND session_id = $2 AND status = 'running' LIMIT 1",
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        if running.is_some() {
            return Ok(ClaimNextChatTurnResult::default());
        }

        let claimed = sqlx::query(
            r#"
            UPDATE agent_chat_turns
            SET status = 'running', started_at = clock_timestamp(),
                leased_until = clock_timestamp() + make_interval(secs => $3),
                lease_owner = $4, claim_generation = claim_generation + 1
            WHERE org_id = $1 AND session_id = $2 AND id = (
                SELECT id FROM agent_chat_turns
                WHERE org_id = $1 AND session_id = $2 AND status = 'queued'
                ORDER BY turn_seq LIMIT 1 FOR UPDATE
            )
            RETURNING id, org_id, session_id, turn_seq, mode, status,
                owner_message_id, agent_message_id, checkpoint_ref, error_summary,
                created_at, started_at, completed_at, leased_until, claim_generation, interrupt_requested_at, interrupt_reason
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .bind(super::backend::CHAT_LEASE.as_seconds_f64())
        .bind(lease_owner)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;
        let Some(row) = claimed else {
            return Ok(ClaimNextChatTurnResult::default());
        };
        let turn = map_chat_turn_row(&row).map_err(map_db_err)?;
        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(ClaimNextChatTurnResult {
            claimed: Some(turn),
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
        let row = sqlx::query(
            "UPDATE agent_chat_turns
             SET interrupt_requested_at = COALESCE(interrupt_requested_at, clock_timestamp()),
                 interrupt_reason = CASE WHEN interrupt_requested_at IS NULL THEN $4 ELSE interrupt_reason END
             WHERE org_id = $1 AND session_id = $2 AND id = $3 AND status = 'running'
             RETURNING id, org_id, session_id, turn_seq, mode, status,
                 owner_message_id, agent_message_id, checkpoint_ref, error_summary,
                 created_at, started_at, completed_at, leased_until, claim_generation, interrupt_requested_at, interrupt_reason"
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .bind(turn_id.as_str())
        .bind(reason)
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;
        match row {
            Some(row) => map_chat_turn_row(&row).map_err(map_db_err),
            None if self
                .get_chat_turn(org_id, session_id, turn_id)
                .await?
                .is_none() =>
            {
                Err(OwnerError::NotFound("chat turn not found"))
            }
            None => Err(OwnerError::Conflict(super::backend::CHAT_TURN_NOT_RUNNING)),
        }
    }

    async fn renew_chat_turn_lease(
        &self,
        claim: &AgentChatTurnRecord,
    ) -> Result<ChatLeaseRenewal, OwnerError> {
        let lock = self.ensure_lease_session().await?;
        let renewed = sqlx::query_as::<_, (bool, Option<String>)>(
            "WITH locked AS (
                SELECT id, leased_until, lease_owner FROM agent_chat_turns
                WHERE org_id = $1 AND session_id = $2 AND id = $3 AND claim_generation = $4
                  AND status = 'running' AND lease_owner = $6
                FOR UPDATE
             ), live AS (
                SELECT id, lease_owner FROM locked WHERE leased_until > clock_timestamp()
             ), renewed AS (
                UPDATE agent_chat_turns t
                SET leased_until = clock_timestamp() + make_interval(secs => $5)
                FROM live WHERE t.id = live.id AND NOT pg_try_advisory_xact_lock_shared(live.lease_owner)
                RETURNING CASE WHEN t.interrupt_requested_at IS NOT NULL
                    THEN COALESCE(t.interrupt_reason, 'Interrupted by owner') END AS reason
             )
             SELECT EXISTS (SELECT FROM renewed), (SELECT reason FROM renewed) FROM live",
        )
        .bind(claim.org_id.as_str())
        .bind(claim.session_id.as_str())
        .bind(claim.id.as_str())
        .bind(claim.claim_generation)
        .bind(super::backend::CHAT_LEASE.as_seconds_f64())
        .bind(self.lease_owner)
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;
        match renewed {
            None => Ok(ChatLeaseRenewal::Lost),
            Some((false, _)) => Err(lock.invalidate()),
            Some((true, Some(reason))) => Ok(ChatLeaseRenewal::InterruptRequested(reason)),
            Some((true, None)) => Ok(ChatLeaseRenewal::Renewed),
        }
    }

    async fn requeue_claimed_chat_turn(
        &self,
        claim: &AgentChatTurnRecord,
    ) -> Result<bool, OwnerError> {
        let res = sqlx::query(
            "UPDATE agent_chat_turns SET status = 'queued', started_at = NULL, leased_until = NULL, lease_owner = NULL
             WHERE org_id = $1 AND session_id = $2 AND id = $3 AND claim_generation = $4
               AND status = 'running' AND lease_owner = $5 AND interrupt_requested_at IS NULL",
        )
        .bind(claim.org_id.as_str())
        .bind(claim.session_id.as_str())
        .bind(claim.id.as_str())
        .bind(claim.claim_generation)
        .bind(self.lease_owner)
        .execute(self.repos.pool())
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;
        Ok(res.rows_affected() == 1)
    }

    async fn complete_chat_turn_with_effects(
        &self,
        input: &CompleteChatTurnInput,
        only_if_orphaned: bool,
        claim_generation: Option<i64>,
        effects: &ChatTurnEffects,
    ) -> Result<(CompleteChatTurnResult, Vec<AgentChatEventRecord>), OwnerError> {
        if !input.status.is_terminal() {
            return Err(OwnerError::BadRequest(
                "chat turn completion status must be terminal",
            ));
        }

        let lock = match claim_generation {
            Some(_) => Some(self.ensure_lease_session().await?),
            None => None,
        };
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let exists = sqlx::query(
            "SELECT id FROM agent_chat_sessions WHERE org_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(input.org_id.as_str())
        .bind(input.session_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        if exists.is_none() {
            return Err(OwnerError::NotFound("chat session not found"));
        }

        // Lock and verify the turn exists and is still non-terminal BEFORE inserting any reply message.
        let existing_turn = sqlx::query(
            r#"
            WITH locked AS (
                SELECT status, leased_until, lease_owner, claim_generation, interrupt_requested_at, interrupt_reason
                FROM agent_chat_turns
                WHERE org_id = $1 AND session_id = $2 AND id = $3
                FOR UPDATE
            )
            SELECT status,
                   CASE WHEN interrupt_requested_at IS NOT NULL
                        THEN COALESCE(interrupt_reason, 'Interrupted by owner') END AS requested_reason,
                   CASE WHEN NOT $4 OR status <> 'running' THEN FALSE
                        WHEN leased_until IS NULL OR leased_until <= clock_timestamp() THEN TRUE
                        WHEN lease_owner IS NOT NULL THEN pg_try_advisory_xact_lock_shared(lease_owner)
                        ELSE FALSE END AS orphaned,
                   CASE WHEN status = 'running' AND claim_generation = $5
                          AND lease_owner = $6 AND leased_until > clock_timestamp()
                        THEN NOT pg_try_advisory_xact_lock_shared(lease_owner)
                   END AS claim_held
            FROM locked
            "#,
        )
        .bind(input.org_id.as_str())
        .bind(input.session_id.as_str())
        .bind(input.turn_id.as_str())
        .bind(only_if_orphaned)
        .bind(claim_generation)
        .bind(self.lease_owner)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        let Some(existing_turn) = existing_turn else {
            return Err(OwnerError::NotFound("chat turn not found"));
        };
        let current_status_str: String = existing_turn
            .try_get("status")
            .map_err(|e| map_db_err(e.into()))?;
        let current_status: ChatTurnStatus = current_status_str
            .parse()
            .map_err(|_| OwnerError::Internal)?;
        let orphaned: bool = existing_turn
            .try_get("orphaned")
            .map_err(|e| map_db_err(e.into()))?;
        if only_if_orphaned && !orphaned {
            return Err(OwnerError::Conflict(super::backend::CHAT_TURN_NOT_ORPHANED));
        }
        if current_status.is_terminal() {
            return Err(OwnerError::Conflict(super::backend::CHAT_TURN_FINALIZED));
        }

        if let Some(lock) = lock
            && !lock.check(
                existing_turn
                    .try_get("claim_held")
                    .map_err(|e| map_db_err(e.into()))?,
            )?
        {
            return Err(OwnerError::Conflict(super::backend::CHAT_CLAIM_LOST));
        }

        let provider_stopped = input.status == ChatTurnStatus::Interrupted;
        let interrupted = existing_turn
            .try_get::<Option<String>, _>("requested_reason")
            .map_err(|e| map_db_err(e.into()))?
            .map(|reason| input.interrupted(reason));
        let input = interrupted.as_ref().unwrap_or(input);
        let mut inserted_msg: Option<AgentChatMessageRecord> = None;
        if let Some(ref msg_in) = input.agent_message {
            let validated_content = validate_chat_message_content(&msg_in.content)
                .map_err(|_| OwnerError::BadRequest("invalid chat message content"))?;
            let (_, msg) =
                insert_chat_message_in_locked_tx(&mut tx, msg_in, &validated_content).await?;
            inserted_msg = Some(msg);
        }

        let now = Utc::now();
        let clean_error = input
            .error_summary
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());
        let clean_cp = input
            .checkpoint_ref
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty());

        let turn_row = sqlx::query(
            r#"
            UPDATE agent_chat_turns
            SET status = $4,
                leased_until = NULL, lease_owner = NULL,
                agent_message_id = COALESCE($5, agent_message_id),
                checkpoint_ref = COALESCE($6, checkpoint_ref),
                error_summary = $7,
                completed_at = $8
            WHERE org_id = $1 AND session_id = $2 AND id = $3
            RETURNING
                id, org_id, session_id, turn_seq, mode, status,
                owner_message_id, agent_message_id, checkpoint_ref, error_summary,
                created_at, started_at, completed_at, leased_until, claim_generation, interrupt_requested_at, interrupt_reason
            "#,
        )
        .bind(input.org_id.as_str())
        .bind(input.session_id.as_str())
        .bind(input.turn_id.as_str())
        .bind(input.status.as_str())
        .bind(inserted_msg.as_ref().map(|m| m.id.as_str()))
        .bind(clean_cp)
        .bind(clean_error)
        .bind(now)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        let Some(turn_row) = turn_row else {
            return Err(OwnerError::NotFound("chat turn not found"));
        };
        let updated_turn = map_chat_turn_row(&turn_row).map_err(map_db_err)?;

        let mut preceding = Vec::new();
        if interrupted.is_none() {
            match &effects.runtime_handle {
                ChatHandleUpdate::Unchanged => {}
                ChatHandleUpdate::Upsert(handle) => {
                    upsert_chat_runtime_handle_in_locked_tx(&mut tx, handle).await?;
                }
                ChatHandleUpdate::Delete => {
                    sqlx::query("DELETE FROM agent_chat_runtime_handles WHERE org_id = $1 AND session_id = $2")
                        .bind(input.org_id.as_str()).bind(input.session_id.as_str())
                        .execute(&mut *tx).await.map_err(|e| map_db_err(map_write_error(e)))?;
                }
            }
        }
        // Matches the checkpoint kept by `CompleteChatTurnInput::interrupted`.
        if interrupted.is_none() || provider_stopped {
            for event in effects.events_for(&updated_turn) {
                preceding.push(insert_chat_event_in_locked_tx(&mut tx, &event).await?);
            }
        }
        let mut event = terminal_chat_event(&updated_turn, inserted_msg.as_ref());
        event.mark_needs_attention = input.mark_needs_attention;
        let persisted = insert_chat_event_in_locked_tx(&mut tx, &event).await?;

        let updated_session = fetch_chat_session_in_tx(&mut tx, &input.org_id, &input.session_id)
            .await
            .map_err(map_db_err)?
            .ok_or(OwnerError::NotFound("chat session not found"))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok((
            (updated_session, updated_turn, inserted_msg, persisted),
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
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let exists = sqlx::query(
            "SELECT id FROM agent_chat_sessions WHERE org_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        if exists.is_none() {
            return Ok(None);
        }

        let clean_reason = reason.trim();
        let err_opt = (!clean_reason.is_empty()).then_some(clean_reason);
        let now = Utc::now();
        let row = sqlx::query(
            r#"
            UPDATE agent_chat_turns
            SET status = 'interrupted',
                error_summary = $4,
                completed_at = $5
            WHERE org_id = $1 AND session_id = $2 AND id = $3 AND status = 'queued'
            RETURNING
                id, org_id, session_id, turn_seq, mode, status,
                owner_message_id, agent_message_id, checkpoint_ref, error_summary,
                created_at, started_at, completed_at, leased_until, claim_generation, interrupt_requested_at, interrupt_reason
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .bind(turn_id.as_str())
        .bind(err_opt)
        .bind(now)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        let Some(row) = row else {
            return Ok(None);
        };
        let turn = map_chat_turn_row(&row).map_err(map_db_err)?;
        let event =
            insert_chat_event_in_locked_tx(&mut tx, &terminal_chat_event(&turn, None)).await?;
        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(Some((turn, event)))
    }

    async fn append_chat_event(
        &self,
        input: &AppendChatEventInput,
    ) -> Result<AgentChatEventRecord, OwnerError> {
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

        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let exists = sqlx::query(
            "SELECT id FROM agent_chat_sessions WHERE org_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(input.org_id.as_str())
        .bind(input.session_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        if exists.is_none() {
            return Err(OwnerError::NotFound("chat session not found"));
        }

        if let Some(ref turn_id) = input.turn_id {
            let active = sqlx::query_scalar::<_, bool>(
                "SELECT status IN ('running', 'queued') FROM agent_chat_turns
                 WHERE org_id = $1 AND session_id = $2 AND id = $3 FOR UPDATE",
            )
            .bind(input.org_id.as_str())
            .bind(input.session_id.as_str())
            .bind(turn_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            match active {
                None => return Err(OwnerError::NotFound("chat turn not found")),
                Some(false) => {
                    return Err(OwnerError::Conflict(super::backend::CHAT_TURN_FINALIZED));
                }
                Some(true) => {}
            }
        }

        let event = insert_chat_event_in_locked_tx(&mut tx, input).await?;
        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(event)
    }

    async fn list_chat_events_since(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        since_seq: i64,
    ) -> Result<Vec<AgentChatEventRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT org_id, session_id, seq, turn_id, event_type, payload_json, created_at
            FROM agent_chat_events
            WHERE org_id = $1 AND session_id = $2 AND seq > $3
            ORDER BY seq ASC
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .bind(since_seq)
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        rows.iter()
            .map(map_chat_event_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn list_chat_events_since_filtered(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        since_seq: i64,
        exclude_historical_deltas: bool,
    ) -> Result<(Vec<AgentChatEventRecord>, i64), OwnerError> {
        let max_seq: i64 = sqlx::query_scalar(
            r#"
            SELECT COALESCE(MAX(seq), 0)::bigint
            FROM agent_chat_events
            WHERE org_id = $1 AND session_id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_one(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let rows = if exclude_historical_deltas {
            sqlx::query(
                r#"
                SELECT e.org_id, e.session_id, e.seq, e.turn_id, e.event_type, e.payload_json, e.created_at
                FROM agent_chat_events e
                LEFT JOIN agent_chat_turns t
                  ON t.org_id = e.org_id AND t.session_id = e.session_id AND t.id = e.turn_id
                WHERE e.org_id = $1
                  AND e.session_id = $2
                  AND e.seq > $3
                  AND (
                    e.event_type <> 'delta_text'
                    OR t.status IN ('queued', 'running')
                  )
                ORDER BY e.seq ASC
                "#,
            )
            .bind(org_id.as_str())
            .bind(session_id.as_str())
            .bind(since_seq)
            .fetch_all(self.repos.pool())
            .await
            .map_err(|e| map_db_err(e.into()))?
        } else {
            sqlx::query(
                r#"
                SELECT org_id, session_id, seq, turn_id, event_type, payload_json, created_at
                FROM agent_chat_events
                WHERE org_id = $1 AND session_id = $2 AND seq > $3
                ORDER BY seq ASC
                "#,
            )
            .bind(org_id.as_str())
            .bind(session_id.as_str())
            .bind(since_seq)
            .fetch_all(self.repos.pool())
            .await
            .map_err(|e| map_db_err(e.into()))?
        };

        let events = rows
            .iter()
            .map(map_chat_event_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)?;
        Ok((events, max_seq))
    }

    async fn list_chat_telemetry_events(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<Vec<AgentChatEventRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT org_id, session_id, seq, turn_id, event_type, payload_json, created_at
            FROM agent_chat_events
            WHERE org_id = $1
              AND session_id = $2
              AND event_type IN ('context_usage_updated', 'context_compacted', 'sub_agent_updated')
            ORDER BY seq ASC
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        rows.iter()
            .map(map_chat_event_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn get_chat_runtime_handle(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<Option<AgentChatRuntimeHandleRecord>, OwnerError> {
        let row = sqlx::query(
            r#"
            SELECT org_id, session_id, runtime_kind, handle_json, updated_at
            FROM agent_chat_runtime_handles
            WHERE org_id = $1 AND session_id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        row.as_ref()
            .map(map_chat_runtime_handle_row)
            .transpose()
            .map_err(map_db_err)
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

        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let exists = sqlx::query(
            "SELECT id FROM agent_chat_sessions WHERE org_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(record.org_id.as_str())
        .bind(record.session_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        if exists.is_none() {
            return Err(OwnerError::NotFound("chat session not found"));
        }

        upsert_chat_runtime_handle_in_locked_tx(&mut tx, record).await?;
        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(())
    }

    async fn delete_chat_runtime_handle(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
    ) -> Result<bool, OwnerError> {
        let res = sqlx::query(
            "DELETE FROM agent_chat_runtime_handles WHERE org_id = $1 AND session_id = $2",
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .execute(self.repos.pool())
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;
        Ok(res.rows_affected() > 0)
    }

    async fn mark_chat_session_read(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        read_seq: Option<i64>,
    ) -> Result<Option<AgentChatSessionRecord>, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let existing = sqlx::query(
            "SELECT last_read_seq FROM agent_chat_sessions WHERE org_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        let Some(existing) = existing else {
            return Ok(None);
        };
        let current_read: i64 = existing
            .try_get("last_read_seq")
            .map_err(|e| map_db_err(e.into()))?;

        let latest_row = sqlx::query(
            "SELECT COALESCE(MAX(seq), 0)::BIGINT AS latest_seq FROM agent_chat_events WHERE org_id = $1 AND session_id = $2",
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        let latest_seq: i64 = latest_row
            .try_get("latest_seq")
            .map_err(|e| map_db_err(e.into()))?;

        let pending_approvals: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*)::BIGINT
            FROM decision_cards
            WHERE org_id = $1
              AND resolution IS NULL
              AND inbox_metadata -> 'chat_approval' ->> 'session_id' = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let pending_questions: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*)::BIGINT
            FROM agent_questions
            WHERE org_id = $1
              AND chat_session_id = $2
              AND status = 'pending'
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let target = read_seq.unwrap_or(latest_seq).clamp(0, latest_seq);
        let next_read = current_read.max(target);
        let clear_attention =
            next_read >= latest_seq && pending_approvals == 0 && pending_questions == 0;
        let force_attention = pending_approvals > 0 || pending_questions > 0;
        let now = Utc::now();

        sqlx::query(
            r#"
            UPDATE agent_chat_sessions
            SET last_read_seq = $3,
                needs_attention = CASE
                    WHEN $4 THEN FALSE
                    WHEN $5 THEN TRUE
                    ELSE needs_attention
                END,
                updated_at = $6
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .bind(next_read)
        .bind(clear_attention)
        .bind(force_attention)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        let updated = fetch_chat_session_in_tx(&mut tx, org_id, session_id)
            .await
            .map_err(map_db_err)?;
        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(updated)
    }

    async fn clear_chat_session_attention_after_approval(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        baseline_seq: i64,
        approval_resolved_seq: i64,
    ) -> Result<Option<AgentChatSessionRecord>, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let existing = sqlx::query(
            "SELECT last_read_seq FROM agent_chat_sessions WHERE org_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        let Some(existing) = existing else {
            return Ok(None);
        };
        let current_read: i64 = existing
            .try_get("last_read_seq")
            .map_err(|e| map_db_err(e.into()))?;

        let latest_seq: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(seq), 0)::BIGINT FROM agent_chat_events WHERE org_id = $1 AND session_id = $2",
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let pending_approvals: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*)::BIGINT
            FROM decision_cards
            WHERE org_id = $1
              AND resolution IS NULL
              AND inbox_metadata -> 'chat_approval' ->> 'session_id' = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let pending_questions: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*)::BIGINT
            FROM agent_questions
            WHERE org_id = $1
              AND chat_session_id = $2
              AND status = 'pending'
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let has_newer_attention: bool = sqlx::query_scalar(
            r#"
            SELECT EXISTS (
                SELECT 1
                FROM agent_chat_events
                WHERE org_id = $1
                  AND session_id = $2
                  AND seq > $3
                  AND seq <> $4
                  AND (
                      event_type IN (
                          'approval_requested',
                          'question_requested',
                          'comms_room_closed',
                          'turn_failed',
                          'turn_interrupted'
                      )
                      OR (
                          event_type = 'approval_resolved'
                          AND COALESCE(payload_json ->> 'approved', '') = 'false'
                      )
                  )
            )
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .bind(baseline_seq)
        .bind(approval_resolved_seq)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let has_intervening_events: bool = sqlx::query_scalar(
            r#"
            SELECT EXISTS (
                SELECT 1
                FROM agent_chat_events
                WHERE org_id = $1
                  AND session_id = $2
                  AND seq > $3
                  AND seq < $4
            )
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .bind(baseline_seq)
        .bind(approval_resolved_seq)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let next_read = if has_intervening_events {
            current_read
        } else {
            let target = approval_resolved_seq.clamp(0, latest_seq);
            current_read.max(target)
        };
        let clear_attention =
            pending_approvals == 0 && pending_questions == 0 && !has_newer_attention;
        let force_attention = pending_approvals > 0 || pending_questions > 0;
        let now = Utc::now();

        sqlx::query(
            r#"
            UPDATE agent_chat_sessions
            SET last_read_seq = $3,
                needs_attention = CASE
                    WHEN $4 THEN FALSE
                    WHEN $5 THEN TRUE
                    ELSE needs_attention
                END,
                updated_at = $6
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .bind(next_read)
        .bind(clear_attention)
        .bind(force_attention)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        let updated = fetch_chat_session_in_tx(&mut tx, org_id, session_id)
            .await
            .map_err(map_db_err)?;
        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(updated)
    }

    async fn clear_chat_session_attention_if_idle(
        &self,
        org_id: &OrgId,
        session_id: &ChatSessionId,
        answered_seq: i64,
    ) -> Result<Option<AgentChatSessionRecord>, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let existing = sqlx::query(
            "SELECT last_read_seq FROM agent_chat_sessions WHERE org_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        let Some(existing) = existing else {
            return Ok(None);
        };
        let last_read_seq: i64 = existing
            .try_get("last_read_seq")
            .map_err(|e| map_db_err(e.into()))?;

        let pending_approvals: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*)::BIGINT
            FROM decision_cards
            WHERE org_id = $1
              AND resolution IS NULL
              AND inbox_metadata -> 'chat_approval' ->> 'session_id' = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let pending_questions: i64 = sqlx::query_scalar(
            r#"
            SELECT COUNT(*)::BIGINT
            FROM agent_questions
            WHERE org_id = $1
              AND chat_session_id = $2
              AND status = 'pending'
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let has_newer_attention: bool = sqlx::query_scalar(
            r#"
            SELECT EXISTS (
                SELECT 1
                FROM agent_chat_events
                WHERE org_id = $1
                  AND session_id = $2
                  AND seq > $3
                  AND (
                      event_type IN (
                          'approval_requested',
                          'question_requested',
                          'turn_failed',
                          'turn_interrupted'
                      )
                      OR (
                          event_type = 'approval_resolved'
                          AND COALESCE(payload_json ->> 'approved', '') = 'false'
                      )
                      OR (
                          event_type = 'comms_room_closed'
                          AND NULLIF(BTRIM(COALESCE(payload_json ->> 'closed_by_agent_name', '')), '') IS NOT NULL
                      )
                  )
            )
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .bind(answered_seq)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let has_unread_non_counter_attention: bool = sqlx::query_scalar(
            r#"
            SELECT EXISTS (
                SELECT 1
                FROM agent_chat_events
                WHERE org_id = $1
                  AND session_id = $2
                  AND seq > $3
                  AND (
                      event_type IN ('turn_failed', 'turn_interrupted')
                      OR (
                          event_type = 'approval_resolved'
                          AND COALESCE(payload_json ->> 'approved', '') = 'false'
                      )
                      OR (
                          event_type = 'comms_room_closed'
                          AND NULLIF(BTRIM(COALESCE(payload_json ->> 'closed_by_agent_name', '')), '') IS NOT NULL
                      )
                  )
            )
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .bind(last_read_seq)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let clear_attention = pending_approvals == 0
            && pending_questions == 0
            && !has_newer_attention
            && !has_unread_non_counter_attention;
        let force_attention =
            pending_approvals > 0 || pending_questions > 0 || has_unread_non_counter_attention;
        let now = Utc::now();

        sqlx::query(
            r#"
            UPDATE agent_chat_sessions
            SET needs_attention = CASE
                    WHEN $3 THEN FALSE
                    WHEN $4 THEN TRUE
                    ELSE needs_attention
                END,
                updated_at = $5
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .bind(clear_attention)
        .bind(force_attention)
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        let updated = fetch_chat_session_in_tx(&mut tx, org_id, session_id)
            .await
            .map_err(map_db_err)?;
        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(updated)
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
        let res = sqlx::query(
            r#"
            UPDATE agent_chat_sessions
            SET worktree_path = $3, updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(session_id.as_str())
        .bind(trimmed)
        .execute(self.repos.pool())
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;
        if res.rows_affected() == 0 {
            return Err(OwnerError::NotFound("chat session not found"));
        }
        Ok(())
    }

    async fn list_runtime_provider_configs(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<RuntimeProviderConfigRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                org_id, runtime_kind, mode, config_json,
                encrypted_secret_blob, secret_nonce,
                enabled, last_verified_at, last_status, last_error,
                created_at, updated_at
            FROM runtime_provider_configs
            WHERE org_id = $1
            ORDER BY runtime_kind ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let mut out = Vec::with_capacity(rows.len());
        for row in &rows {
            match map_runtime_provider_config_row(row) {
                Ok(record) => out.push(record),
                Err(err) => {
                    let org_id = row
                        .try_get::<String, _>("org_id")
                        .unwrap_or_else(|_| "<unknown>".to_string());
                    let runtime_kind = row
                        .try_get::<String, _>("runtime_kind")
                        .unwrap_or_else(|_| "<unknown>".to_string());
                    tracing::warn!(
                        org_id = %org_id,
                        runtime_kind = %runtime_kind,
                        error = %err,
                        "skipping malformed runtime_provider_configs row during hydration"
                    );
                }
            }
        }
        Ok(out)
    }

    async fn get_runtime_provider_config(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
    ) -> Result<Option<RuntimeProviderConfigRecord>, OwnerError> {
        let row = sqlx::query(
            r#"
            SELECT
                org_id, runtime_kind, mode, config_json,
                encrypted_secret_blob, secret_nonce,
                enabled, last_verified_at, last_status, last_error,
                created_at, updated_at
            FROM runtime_provider_configs
            WHERE org_id = $1 AND runtime_kind = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(runtime_kind_to_str(runtime_kind))
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        row.as_ref()
            .map(map_runtime_provider_config_row)
            .transpose()
            .map_err(map_db_err)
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
        match (&record.encrypted_secret_blob, &record.secret_nonce) {
            (None, None) => {}
            (Some(_), Some(nonce)) if nonce.len() == 12 => {}
            _ => {
                return Err(OwnerError::BadRequest(
                    "provider secret ciphertext and 12-byte nonce must be paired",
                ));
            }
        }
        let row = sqlx::query(
            r#"
            INSERT INTO runtime_provider_configs (
                org_id, runtime_kind, mode, config_json,
                encrypted_secret_blob, secret_nonce,
                enabled, last_verified_at, last_status, last_error,
                created_at, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
            ON CONFLICT (org_id, runtime_kind)
            DO UPDATE SET
                mode = EXCLUDED.mode,
                config_json = EXCLUDED.config_json,
                encrypted_secret_blob = EXCLUDED.encrypted_secret_blob,
                secret_nonce = EXCLUDED.secret_nonce,
                enabled = EXCLUDED.enabled,
                last_verified_at = EXCLUDED.last_verified_at,
                last_status = EXCLUDED.last_status,
                last_error = EXCLUDED.last_error,
                updated_at = EXCLUDED.updated_at
            RETURNING
                org_id, runtime_kind, mode, config_json,
                encrypted_secret_blob, secret_nonce,
                enabled, last_verified_at, last_status, last_error,
                created_at, updated_at
            "#,
        )
        .bind(record.org_id.as_str())
        .bind(runtime_kind_to_str(record.runtime_kind))
        .bind(record.mode.trim())
        .bind(sqlx::types::Json(&record.config_json))
        .bind(record.encrypted_secret_blob.as_deref())
        .bind(record.secret_nonce.as_deref())
        .bind(record.enabled)
        .bind(record.last_verified_at)
        .bind(record.last_status.as_deref())
        .bind(record.last_error.as_deref())
        .bind(record.created_at)
        .bind(record.updated_at)
        .fetch_one(self.repos.pool())
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        map_runtime_provider_config_row(&row).map_err(map_db_err)
    }

    async fn list_all_runtime_provider_configs(
        &self,
    ) -> Result<Vec<RuntimeProviderConfigRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                org_id, runtime_kind, mode, config_json,
                encrypted_secret_blob, secret_nonce,
                enabled, last_verified_at, last_status, last_error,
                created_at, updated_at
            FROM runtime_provider_configs
            ORDER BY org_id ASC, runtime_kind ASC
            "#,
        )
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let mut out = Vec::with_capacity(rows.len());
        for row in &rows {
            match map_runtime_provider_config_row(row) {
                Ok(record) => out.push(record),
                Err(err) => {
                    let org_id = row
                        .try_get::<String, _>("org_id")
                        .unwrap_or_else(|_| "<unknown>".to_string());
                    let runtime_kind = row
                        .try_get::<String, _>("runtime_kind")
                        .unwrap_or_else(|_| "<unknown>".to_string());
                    tracing::warn!(
                        org_id = %org_id,
                        runtime_kind = %runtime_kind,
                        error = %err,
                        "skipping malformed runtime_provider_configs row during hydration"
                    );
                }
            }
        }
        Ok(out)
    }

    async fn list_linked_hosts(&self, org_id: &OrgId) -> Result<Vec<LinkedHostRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, name, kind, token_hash, status,
                hostname, os, arch, daemon_version,
                installed_runtimes_json, max_concurrent_runs, last_seen_at,
                created_at, updated_at
            FROM linked_hosts
            WHERE org_id = $1 AND status = 'active'
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        rows.iter()
            .map(map_linked_host_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn get_linked_host(
        &self,
        org_id: &OrgId,
        host_id: &HostId,
    ) -> Result<Option<LinkedHostRecord>, OwnerError> {
        let row = sqlx::query(
            r#"
            SELECT
                id, org_id, name, kind, token_hash, status,
                hostname, os, arch, daemon_version,
                installed_runtimes_json, max_concurrent_runs, last_seen_at,
                created_at, updated_at
            FROM linked_hosts
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(host_id.as_str())
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        row.as_ref()
            .map(map_linked_host_row)
            .transpose()
            .map_err(map_db_err)
    }

    async fn find_linked_host_by_token_hash(
        &self,
        token_hash: &str,
    ) -> Result<Option<LinkedHostRecord>, OwnerError> {
        let row = sqlx::query(
            r#"
            SELECT
                id, org_id, name, kind, token_hash, status,
                hostname, os, arch, daemon_version,
                installed_runtimes_json, max_concurrent_runs, last_seen_at,
                created_at, updated_at
            FROM linked_hosts
            WHERE token_hash = $1
            "#,
        )
        .bind(token_hash)
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        row.as_ref()
            .map(map_linked_host_row)
            .transpose()
            .map_err(map_db_err)
    }

    async fn create_host_pairing_token(
        &self,
        record: &HostPairingTokenRecord,
    ) -> Result<HostPairingTokenRecord, OwnerError> {
        let row = sqlx::query(
            r#"
            INSERT INTO host_pairing_tokens (
                id, org_id, token_hash, label, expires_at,
                consumed_at, consumed_host_id, created_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            RETURNING
                id, org_id, token_hash, label, expires_at,
                consumed_at, consumed_host_id, created_at
            "#,
        )
        .bind(&record.id)
        .bind(record.org_id.as_str())
        .bind(&record.token_hash)
        .bind(record.label.as_deref())
        .bind(record.expires_at)
        .bind(record.consumed_at)
        .bind(record.consumed_host_id.as_ref().map(HostId::as_str))
        .bind(record.created_at)
        .fetch_one(self.repos.pool())
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        map_host_pairing_token_row(&row).map_err(map_db_err)
    }

    async fn consume_host_pairing_token_and_create_host(
        &self,
        input: &ConsumeHostPairingInput,
    ) -> Result<LinkedHostRecord, OwnerError> {
        if !input.installed_runtimes_json.is_object() {
            return Err(OwnerError::BadRequest(
                "installed_runtimes_json must be a JSON object",
            ));
        }

        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let pairing_row = sqlx::query(
            r#"
            SELECT id, org_id, label, expires_at, consumed_at
            FROM host_pairing_tokens
            WHERE token_hash = $1
            FOR UPDATE
            "#,
        )
        .bind(&input.pairing_token_hash)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let Some(pairing_row) = pairing_row else {
            return Err(OwnerError::Unauthorized("invalid or expired pairing token"));
        };

        let pairing_id: String = pairing_row
            .try_get("id")
            .map_err(|e| map_db_err(e.into()))?;
        let org_id_raw: String = pairing_row
            .try_get("org_id")
            .map_err(|e| map_db_err(e.into()))?;
        let label: Option<String> = pairing_row
            .try_get("label")
            .map_err(|e| map_db_err(e.into()))?;
        let expires_at: DateTime<Utc> = pairing_row
            .try_get("expires_at")
            .map_err(|e| map_db_err(e.into()))?;
        let consumed_at: Option<DateTime<Utc>> = pairing_row
            .try_get("consumed_at")
            .map_err(|e| map_db_err(e.into()))?;

        if consumed_at.is_some() || expires_at <= input.now {
            return Err(OwnerError::Unauthorized("invalid or expired pairing token"));
        }

        let host_name = input
            .requested_name
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| label.as_deref().map(str::trim).filter(|s| !s.is_empty()))
            .or_else(|| {
                input
                    .hostname
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            })
            .unwrap_or("Remote Host");

        sqlx::query(
            r#"
            UPDATE host_pairing_tokens
            SET consumed_at = $2, consumed_host_id = $3
            WHERE id = $1
            "#,
        )
        .bind(&pairing_id)
        .bind(input.now)
        .bind(input.host_id.as_str())
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let host_row = sqlx::query(
            r#"
            INSERT INTO linked_hosts (
                id, org_id, name, kind, token_hash, status,
                hostname, os, arch, daemon_version,
                installed_runtimes_json, max_concurrent_runs, last_seen_at,
                created_at, updated_at
            )
            VALUES ($1, $2, $3, 'remote', $4, 'active', $5, $6, $7, $8, $9, NULL, $10, $10, $10)
            RETURNING
                id, org_id, name, kind, token_hash, status,
                hostname, os, arch, daemon_version,
                installed_runtimes_json, max_concurrent_runs, last_seen_at,
                created_at, updated_at
            "#,
        )
        .bind(input.host_id.as_str())
        .bind(&org_id_raw)
        .bind(host_name)
        .bind(&input.host_token_hash)
        .bind(input.hostname.as_deref())
        .bind(input.os.as_deref())
        .bind(input.arch.as_deref())
        .bind(input.daemon_version.as_deref())
        .bind(sqlx::types::Json(&input.installed_runtimes_json))
        .bind(input.now)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        map_linked_host_row(&host_row).map_err(map_db_err)
    }

    async fn update_linked_host_presence(
        &self,
        input: &UpdateLinkedHostPresenceInput,
    ) -> Result<Option<LinkedHostRecord>, OwnerError> {
        let row = sqlx::query(
            r#"
            UPDATE linked_hosts
            SET hostname = COALESCE($2, hostname),
                os = COALESCE($3, os),
                arch = COALESCE($4, arch),
                daemon_version = COALESCE($5, daemon_version),
                installed_runtimes_json = CASE
                    WHEN jsonb_typeof($6) = 'object' THEN $6
                    ELSE installed_runtimes_json
                END,
                last_seen_at = $7,
                updated_at = $7
            WHERE id = $1 AND kind = 'remote' AND status = 'active'
            RETURNING
                id, org_id, name, kind, token_hash, status,
                hostname, os, arch, daemon_version,
                installed_runtimes_json, max_concurrent_runs, last_seen_at,
                created_at, updated_at
            "#,
        )
        .bind(input.host_id.as_str())
        .bind(input.hostname.as_deref())
        .bind(input.os.as_deref())
        .bind(input.arch.as_deref())
        .bind(input.daemon_version.as_deref())
        .bind(sqlx::types::Json(&input.installed_runtimes_json))
        .bind(input.last_seen_at)
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        row.as_ref()
            .map(map_linked_host_row)
            .transpose()
            .map_err(map_db_err)
    }

    async fn update_linked_host(
        &self,
        input: &UpdateLinkedHostInput,
    ) -> Result<Option<LinkedHostRecord>, OwnerError> {
        let update_limit = input.max_concurrent_runs.is_some();
        let next_limit_i32: Option<i32> = match input.max_concurrent_runs.flatten() {
            Some(v) => Some(i32::try_from(v).map_err(|_| {
                OwnerError::BadRequest("max_concurrent_runs is out of supported range")
            })?),
            None => None,
        };

        let trimmed_name = input.name.as_deref().map(str::trim);
        if input.host_id.is_local() {
            let row = sqlx::query(
                r#"
                INSERT INTO linked_hosts (
                    id, org_id, name, kind, token_hash, status,
                    installed_runtimes_json, max_concurrent_runs,
                    created_at, updated_at
                )
                VALUES ($1, $2, COALESCE($5, 'Local Host'), 'local', NULL, 'active', '{}'::jsonb, $3, NOW(), NOW())
                ON CONFLICT (org_id, id) DO UPDATE
                SET name = COALESCE($5, linked_hosts.name),
                    max_concurrent_runs = CASE
                        WHEN $4 THEN $3
                        ELSE linked_hosts.max_concurrent_runs
                    END,
                    updated_at = NOW()
                RETURNING
                    id, org_id, name, kind, token_hash, status,
                    hostname, os, arch, daemon_version,
                    installed_runtimes_json, max_concurrent_runs, last_seen_at,
                    created_at, updated_at
                "#,
            )
            .bind(input.host_id.as_str())
            .bind(input.org_id.as_str())
            .bind(next_limit_i32)
            .bind(update_limit)
            .bind(trimmed_name)
            .fetch_one(self.repos.pool())
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;

            return map_linked_host_row(&row).map(Some).map_err(map_db_err);
        }

        let row = sqlx::query(
            r#"
            UPDATE linked_hosts
            SET name = COALESCE($3, name),
                max_concurrent_runs = CASE
                    WHEN $4 THEN $5
                    ELSE max_concurrent_runs
                END,
                updated_at = NOW()
            WHERE org_id = $1 AND id = $2 AND kind = 'remote' AND status = 'active'
            RETURNING
                id, org_id, name, kind, token_hash, status,
                hostname, os, arch, daemon_version,
                installed_runtimes_json, max_concurrent_runs, last_seen_at,
                created_at, updated_at
            "#,
        )
        .bind(input.org_id.as_str())
        .bind(input.host_id.as_str())
        .bind(trimmed_name)
        .bind(update_limit)
        .bind(next_limit_i32)
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        row.as_ref()
            .map(map_linked_host_row)
            .transpose()
            .map_err(map_db_err)
    }

    async fn revoke_linked_host(
        &self,
        org_id: &OrgId,
        host_id: &HostId,
    ) -> Result<bool, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let existing = sqlx::query(
            r#"
            SELECT 1
            FROM linked_hosts
            WHERE org_id = $1 AND id = $2 AND kind = 'remote' AND status = 'active'
            FOR UPDATE
            "#,
        )
        .bind(org_id.as_str())
        .bind(host_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        if existing.is_none() {
            return Ok(false);
        }

        let assigned = sqlx::query(
            r#"
            SELECT 1
            FROM agents
            WHERE org_id = $1
              AND host_id = $2
              AND status IN ('active', 'paused')
            LIMIT 1
            "#,
        )
        .bind(org_id.as_str())
        .bind(host_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        if assigned.is_some() {
            return Err(OwnerError::Conflict(
                "cannot unlink host while active or paused agents are assigned to it; reassign or disable them first",
            ));
        }

        sqlx::query(
            r#"
            UPDATE linked_hosts
            SET status = 'revoked', updated_at = NOW()
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(host_id.as_str())
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(true)
    }

    async fn list_agent_harness_auth_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<AgentHarnessAuthRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                agent_id, org_id, runtime_kind, mode, config_json,
                encrypted_secret_blob, secret_nonce, account_hint,
                last_verified_at, last_status, last_error,
                created_at, updated_at
            FROM agent_harness_auth
            WHERE org_id = $1
            ORDER BY agent_id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        rows.iter()
            .map(map_agent_harness_auth_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn get_agent_harness_auth(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<AgentHarnessAuthRecord>, OwnerError> {
        let row = sqlx::query(
            r#"
            SELECT
                agent_id, org_id, runtime_kind, mode, config_json,
                encrypted_secret_blob, secret_nonce, account_hint,
                last_verified_at, last_status, last_error,
                created_at, updated_at
            FROM agent_harness_auth
            WHERE org_id = $1 AND agent_id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(agent_id.as_str())
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        row.as_ref()
            .map(map_agent_harness_auth_row)
            .transpose()
            .map_err(map_db_err)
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
        let row = sqlx::query(
            r#"
            INSERT INTO agent_harness_auth (
                agent_id, org_id, runtime_kind, mode, config_json,
                encrypted_secret_blob, secret_nonce, account_hint,
                last_verified_at, last_status, last_error,
                created_at, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13)
            ON CONFLICT (agent_id)
            DO UPDATE SET
                runtime_kind = EXCLUDED.runtime_kind,
                mode = EXCLUDED.mode,
                config_json = EXCLUDED.config_json,
                encrypted_secret_blob = EXCLUDED.encrypted_secret_blob,
                secret_nonce = EXCLUDED.secret_nonce,
                account_hint = EXCLUDED.account_hint,
                last_verified_at = EXCLUDED.last_verified_at,
                last_status = EXCLUDED.last_status,
                last_error = EXCLUDED.last_error,
                updated_at = EXCLUDED.updated_at
            WHERE agent_harness_auth.org_id = EXCLUDED.org_id
            RETURNING
                agent_id, org_id, runtime_kind, mode, config_json,
                encrypted_secret_blob, secret_nonce, account_hint,
                last_verified_at, last_status, last_error,
                created_at, updated_at
            "#,
        )
        .bind(record.agent_id.as_str())
        .bind(record.org_id.as_str())
        .bind(runtime_kind_to_str(record.runtime_kind))
        .bind(record.mode.trim())
        .bind(sqlx::types::Json(&record.config_json))
        .bind(record.encrypted_secret_blob.as_deref())
        .bind(record.secret_nonce.as_deref())
        .bind(record.account_hint.as_deref())
        .bind(record.last_verified_at)
        .bind(record.last_status.as_deref())
        .bind(record.last_error.as_deref())
        .bind(record.created_at)
        .bind(record.updated_at)
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|e| {
            if let sqlx::Error::Database(ref db_err) = e
                && db_err.code().as_deref() == Some("23503")
            {
                return OwnerError::NotFound("agent not found in organization");
            }
            map_db_err(map_write_error(e))
        })?;

        let Some(row) = row else {
            return Err(OwnerError::NotFound("agent not found in organization"));
        };
        map_agent_harness_auth_row(&row).map_err(map_db_err)
    }

    async fn delete_agent_harness_auth(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<bool, OwnerError> {
        let res = sqlx::query("DELETE FROM agent_harness_auth WHERE org_id = $1 AND agent_id = $2")
            .bind(org_id.as_str())
            .bind(agent_id.as_str())
            .execute(self.repos.pool())
            .await
            .map_err(|e| map_db_err(e.into()))?;
        Ok(res.rows_affected() > 0)
    }

    async fn list_org_runtime_model_policies(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<OrgRuntimeModelPolicyRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT org_id, runtime_kind, allowed_models, updated_at
            FROM org_runtime_model_policies
            WHERE org_id = $1
            ORDER BY runtime_kind ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        rows.iter()
            .map(map_org_runtime_model_policy_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn get_org_runtime_model_policy(
        &self,
        org_id: &OrgId,
        runtime_kind: RuntimeKind,
    ) -> Result<Option<OrgRuntimeModelPolicyRecord>, OwnerError> {
        let row = sqlx::query(
            r#"
            SELECT org_id, runtime_kind, allowed_models, updated_at
            FROM org_runtime_model_policies
            WHERE org_id = $1 AND runtime_kind = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(runtime_kind_to_str(runtime_kind))
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        row.as_ref()
            .map(map_org_runtime_model_policy_row)
            .transpose()
            .map_err(map_db_err)
    }

    async fn upsert_org_runtime_model_policy(
        &self,
        record: &OrgRuntimeModelPolicyRecord,
    ) -> Result<OrgRuntimeModelPolicyRecord, OwnerError> {
        let row = sqlx::query(
            r#"
            INSERT INTO org_runtime_model_policies (org_id, runtime_kind, allowed_models, updated_at)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (org_id, runtime_kind)
            DO UPDATE SET
                allowed_models = EXCLUDED.allowed_models,
                updated_at = EXCLUDED.updated_at
            RETURNING org_id, runtime_kind, allowed_models, updated_at
            "#,
        )
        .bind(record.org_id.as_str())
        .bind(runtime_kind_to_str(record.runtime_kind))
        .bind(&record.allowed_models)
        .bind(record.updated_at)
        .fetch_one(self.repos.pool())
        .await
        .map_err(|e| {
            if let sqlx::Error::Database(ref db_err) = e
                && db_err.code().as_deref() == Some("23503")
            {
                return OwnerError::NotFound("organization not found");
            }
            map_db_err(map_write_error(e))
        })?;

        map_org_runtime_model_policy_row(&row).map_err(map_db_err)
    }

    async fn list_comms_rooms_for_org(
        &self,
        org_id: &OrgId,
        status: Option<CommsRoomStatus>,
        limit: usize,
    ) -> Result<Vec<CommsRoomRecord>, OwnerError> {
        let limit_i64 = i64::try_from(limit.min(500)).unwrap_or(500);
        let rows = if let Some(st) = status {
            sqlx::query(
                r#"
                SELECT
                    id, org_id, title, topic, kind, status, pause_reason,
                    created_by_agent_id, created_by_owner, parent_chat_session_id,
                    product_id, project_id, ticket_id, turn_count, turn_limit,
                    escalation_card_id, created_at, updated_at, closed_at
                FROM agent_comms_rooms
                WHERE org_id = $1 AND status = $2
                ORDER BY updated_at DESC, id ASC
                LIMIT $3
                "#,
            )
            .bind(org_id.as_str())
            .bind(st.as_str())
            .bind(limit_i64)
            .fetch_all(self.repos.pool())
            .await
            .map_err(|e| map_db_err(e.into()))?
        } else {
            sqlx::query(
                r#"
                SELECT
                    id, org_id, title, topic, kind, status, pause_reason,
                    created_by_agent_id, created_by_owner, parent_chat_session_id,
                    product_id, project_id, ticket_id, turn_count, turn_limit,
                    escalation_card_id, created_at, updated_at, closed_at
                FROM agent_comms_rooms
                WHERE org_id = $1
                ORDER BY updated_at DESC, id ASC
                LIMIT $2
                "#,
            )
            .bind(org_id.as_str())
            .bind(limit_i64)
            .fetch_all(self.repos.pool())
            .await
            .map_err(|e| map_db_err(e.into()))?
        };
        rows.iter()
            .map(map_comms_room_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn get_comms_room(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<Option<CommsRoomRecord>, OwnerError> {
        let row = sqlx::query(
            r#"
            SELECT
                id, org_id, title, topic, kind, status, pause_reason,
                created_by_agent_id, created_by_owner, parent_chat_session_id,
                product_id, project_id, ticket_id, turn_count, turn_limit,
                escalation_card_id, created_at, updated_at, closed_at
            FROM agent_comms_rooms
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;
        row.as_ref()
            .map(map_comms_room_row)
            .transpose()
            .map_err(map_db_err)
    }

    async fn create_comms_room(
        &self,
        input: &NewCommsRoomInput,
    ) -> Result<(CommsRoomRecord, Vec<CommsParticipantRecord>), OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let r = &input.room;
        if let Some(ref creator_id) = r.created_by_agent_id {
            let exists =
                sqlx::query("SELECT 1 FROM agents WHERE org_id = $1 AND id = $2 FOR NO KEY UPDATE")
                    .bind(r.org_id.as_str())
                    .bind(creator_id.as_str())
                    .fetch_optional(&mut *tx)
                    .await
                    .map_err(|e| map_db_err(e.into()))?;
            if exists.is_none() {
                return Err(OwnerError::NotFound(
                    "creator agent not found in organization",
                ));
            }
            let active_count: i64 = sqlx::query_scalar(
                r#"
                SELECT COUNT(*)::BIGINT
                FROM agent_comms_rooms
                WHERE org_id = $1
                  AND created_by_agent_id = $2
                  AND status <> 'closed'
                "#,
            )
            .bind(r.org_id.as_str())
            .bind(creator_id.as_str())
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            if active_count >= MAX_ACTIVE_COMMS_ROOMS_PER_AGENT as i64 {
                return Err(OwnerError::Conflict(
                    "agent has reached the maximum number of active communication rooms",
                ));
            }
        }

        let room_row = sqlx::query(
            r#"
            INSERT INTO agent_comms_rooms (
                id, org_id, title, topic, kind, status, pause_reason,
                created_by_agent_id, created_by_owner, parent_chat_session_id,
                product_id, project_id, ticket_id, turn_count, turn_limit,
                escalation_card_id, created_at, updated_at, closed_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19)
            RETURNING
                id, org_id, title, topic, kind, status, pause_reason,
                created_by_agent_id, created_by_owner, parent_chat_session_id,
                product_id, project_id, ticket_id, turn_count, turn_limit,
                escalation_card_id, created_at, updated_at, closed_at
            "#,
        )
        .bind(r.id.as_str())
        .bind(r.org_id.as_str())
        .bind(&r.title)
        .bind(&r.topic)
        .bind(r.kind.as_str())
        .bind(r.status.as_str())
        .bind(r.pause_reason.as_deref())
        .bind(r.created_by_agent_id.as_ref().map(AgentId::as_str))
        .bind(r.created_by_owner)
        .bind(r.parent_chat_session_id.as_ref().map(ChatSessionId::as_str))
        .bind(r.product_id.as_ref().map(ProductId::as_str))
        .bind(r.project_id.as_ref().map(ProjectId::as_str))
        .bind(r.ticket_id.as_ref().map(TicketId::as_str))
        .bind(r.turn_count)
        .bind(r.turn_limit)
        .bind(r.escalation_card_id.as_ref().map(DecisionCardId::as_str))
        .bind(r.created_at)
        .bind(r.updated_at)
        .bind(r.closed_at)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        let mut participants = Vec::with_capacity(input.participants.len());
        for p in &input.participants {
            let p_row = sqlx::query(
                r#"
                INSERT INTO agent_comms_participants (
                    room_id, agent_id, org_id, invited_by_agent_id, invited_by_owner, joined_at
                )
                VALUES ($1, $2, $3, $4, $5, $6)
                RETURNING room_id, agent_id, org_id, invited_by_agent_id, invited_by_owner, joined_at
                "#,
            )
            .bind(p.room_id.as_str())
            .bind(p.agent_id.as_str())
            .bind(p.org_id.as_str())
            .bind(p.invited_by_agent_id.as_ref().map(AgentId::as_str))
            .bind(p.invited_by_owner)
            .bind(p.joined_at)
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;
            participants.push(map_comms_participant_row(&p_row).map_err(map_db_err)?);
        }

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        let room = map_comms_room_row(&room_row).map_err(map_db_err)?;
        Ok((room, participants))
    }

    async fn list_comms_participants(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<Vec<CommsParticipantRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT room_id, agent_id, org_id, invited_by_agent_id, invited_by_owner, joined_at
            FROM agent_comms_participants
            WHERE org_id = $1 AND room_id = $2
            ORDER BY joined_at ASC, agent_id ASC
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;
        rows.iter()
            .map(map_comms_participant_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn list_comms_participants_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<CommsParticipantRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT room_id, agent_id, org_id, invited_by_agent_id, invited_by_owner, joined_at
            FROM agent_comms_participants
            WHERE org_id = $1
            ORDER BY joined_at ASC, agent_id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;
        rows.iter()
            .map(map_comms_participant_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn add_comms_participant(
        &self,
        participant: &CommsParticipantRecord,
        upgrade_to_cross_team: bool,
    ) -> Result<CommsParticipantRecord, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let room_row = sqlx::query(
            r#"
            SELECT status
            FROM agent_comms_rooms
            WHERE org_id = $1 AND id = $2
            FOR UPDATE
            "#,
        )
        .bind(participant.org_id.as_str())
        .bind(participant.room_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let Some(room_row) = room_row else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let status_str: String = room_row
            .try_get("status")
            .map_err(|e| map_db_err(e.into()))?;
        if status_str == "closed" {
            return Err(OwnerError::Conflict(
                "cannot invite participants to a closed room",
            ));
        }

        let p_row = sqlx::query(
            r#"
            INSERT INTO agent_comms_participants (
                room_id, agent_id, org_id, invited_by_agent_id, invited_by_owner, joined_at
            )
            VALUES ($1, $2, $3, $4, $5, $6)
            RETURNING room_id, agent_id, org_id, invited_by_agent_id, invited_by_owner, joined_at
            "#,
        )
        .bind(participant.room_id.as_str())
        .bind(participant.agent_id.as_str())
        .bind(participant.org_id.as_str())
        .bind(
            participant
                .invited_by_agent_id
                .as_ref()
                .map(AgentId::as_str),
        )
        .bind(participant.invited_by_owner)
        .bind(participant.joined_at)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        if upgrade_to_cross_team {
            sqlx::query(
                r#"
                UPDATE agent_comms_rooms
                SET kind = 'cross_team',
                    updated_at = GREATEST(updated_at + interval '1 microsecond', NOW())
                WHERE org_id = $1 AND id = $2
                "#,
            )
            .bind(participant.org_id.as_str())
            .bind(participant.room_id.as_str())
            .execute(&mut *tx)
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;
        } else {
            sqlx::query(
                r#"
                UPDATE agent_comms_rooms
                SET updated_at = GREATEST(updated_at + interval '1 microsecond', NOW())
                WHERE org_id = $1 AND id = $2
                "#,
            )
            .bind(participant.org_id.as_str())
            .bind(participant.room_id.as_str())
            .execute(&mut *tx)
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;
        }

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        map_comms_participant_row(&p_row).map_err(map_db_err)
    }

    async fn list_comms_messages(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<Vec<CommsMessageRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, room_id, seq, sender_kind, sender_agent_id, turn_id,
                content, mentioned_agent_ids, model, tool_summary_json, created_at
            FROM agent_comms_messages
            WHERE org_id = $1 AND room_id = $2
            ORDER BY seq ASC
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;
        rows.iter()
            .map(map_comms_message_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn list_latest_comms_messages_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<HashMap<RoomId, (CommsMessageRecord, u64)>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                latest.id,
                latest.org_id,
                latest.room_id,
                latest.seq,
                latest.sender_kind,
                latest.sender_agent_id,
                latest.turn_id,
                latest.content,
                latest.mentioned_agent_ids,
                latest.model,
                latest.tool_summary_json,
                latest.created_at,
                stats.msg_count
            FROM (
                SELECT DISTINCT ON (room_id)
                    id, org_id, room_id, seq, sender_kind, sender_agent_id, turn_id,
                    content, mentioned_agent_ids, model, tool_summary_json, created_at
                FROM agent_comms_messages
                WHERE org_id = $1
                ORDER BY room_id, seq DESC
            ) latest
            JOIN (
                SELECT room_id, COUNT(*)::BIGINT AS msg_count
                FROM agent_comms_messages
                WHERE org_id = $1
                GROUP BY room_id
            ) stats ON stats.room_id = latest.room_id
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let mut out = HashMap::with_capacity(rows.len());
        for row in &rows {
            let msg = map_comms_message_row(row).map_err(map_db_err)?;
            let count: i64 = row.try_get("msg_count").map_err(|e| map_db_err(e.into()))?;
            out.insert(
                msg.room_id.clone(),
                (msg, u64::try_from(count).unwrap_or(0)),
            );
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
        // Reconnect before taking a pool slot and the room row lock. The
        // transaction below still fences the reply against a superseded claim.
        let checked_claim = match claim {
            Some(claim) => Some((claim, self.ensure_lease_session().await?)),
            None => None,
        };
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let room_row = sqlx::query(
            r#"
            SELECT
                id, org_id, title, topic, kind, status, pause_reason,
                created_by_agent_id, created_by_owner, parent_chat_session_id,
                product_id, project_id, ticket_id, turn_count, turn_limit,
                escalation_card_id, created_at, updated_at, closed_at
            FROM agent_comms_rooms
            WHERE org_id = $1 AND id = $2
            FOR UPDATE
            "#,
        )
        .bind(input.org_id.as_str())
        .bind(input.room_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let Some(room_row) = room_row else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let mut room = map_comms_room_row(&room_row).map_err(map_db_err)?;
        if input.sender_kind == CommsMessageSenderKind::Agent
            && let Some(ref sender_id) = input.sender_agent_id
        {
            let is_member = sqlx::query(
                r#"
                SELECT 1
                FROM agent_comms_participants
                WHERE org_id = $1 AND room_id = $2 AND agent_id = $3
                "#,
            )
            .bind(input.org_id.as_str())
            .bind(input.room_id.as_str())
            .bind(sender_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            if is_member.is_none() {
                return Err(OwnerError::Forbidden(
                    "agent is not a participant in this room",
                ));
            }
        }

        // Idempotent retry guard: if this exact `(org_id, room_id, message_id)` was already
        // committed (e.g. a retry after a transient commit-ack drop), return the existing row
        // without mutating room state or inserting duplicate messages/turns.
        let existing_msg_row = sqlx::query(
            r#"
            SELECT
                id, org_id, room_id, seq, sender_kind, sender_agent_id, turn_id,
                content, mentioned_agent_ids, model, tool_summary_json, created_at
            FROM agent_comms_messages
            WHERE org_id = $1 AND room_id = $2 AND id = $3
            "#,
        )
        .bind(input.org_id.as_str())
        .bind(input.room_id.as_str())
        .bind(input.id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        if let Some(existing_row) = existing_msg_row {
            let existing_msg = map_comms_message_row(&existing_row).map_err(map_db_err)?;
            return Ok(AppendCommsMessageResult {
                room,
                message: existing_msg,
                enqueued_turns: Vec::new(),
                resumed_from_owner_input: false,
                already_existed: true,
                persisted_events: Vec::new(),
            });
        }

        if room.status.is_closed() {
            return Err(OwnerError::Conflict(COMMS_ERR_ROOM_CLOSED));
        }

        if let Some((claim, lock)) = checked_claim {
            if room.status != CommsRoomStatus::Active {
                return Err(OwnerError::Conflict(COMMS_ERR_ROOM_NOT_ACTIVE));
            }
            let held = sqlx::query_scalar(
                "WITH locked AS (
                    SELECT leased_until, lease_owner FROM agent_comms_turns
                    WHERE org_id = $1 AND room_id = $2 AND id = $3 AND status = 'running'
                      AND started_at = $4 AND lease_owner = $5
                    FOR UPDATE
                 )
                 SELECT NOT pg_try_advisory_xact_lock_shared(lease_owner)
                 FROM locked WHERE leased_until > clock_timestamp()",
            )
            .bind(input.org_id.as_str())
            .bind(input.room_id.as_str())
            .bind(claim.id.as_str())
            .bind(claim.started_at)
            .bind(self.lease_owner)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            if input.turn_id.as_ref() != Some(&claim.id) || !lock.check(held)? {
                return Err(OwnerError::Conflict("comms turn lease lost"));
            }
        }

        let now = Utc::now();
        let mut resumed_from_owner_input = false;
        if room.status == CommsRoomStatus::NeedsOwnerInput && input.resume_from_owner_input {
            if input.require_no_escalation_card {
                if room.escalation_card_id.is_some() {
                    return Err(OwnerError::Conflict(COMMS_ERR_ESCALATION_CARD_MISMATCH));
                }
                let has_pending_questions: bool = sqlx::query_scalar(
                    r#"
                    SELECT EXISTS (
                        SELECT 1
                        FROM agent_questions
                        WHERE org_id = $1
                          AND comms_room_id = $2
                          AND status = 'pending'
                    )
                    "#,
                )
                .bind(input.org_id.as_str())
                .bind(input.room_id.as_str())
                .fetch_one(&mut *tx)
                .await
                .map_err(|e| map_db_err(e.into()))?;
                if has_pending_questions {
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

        let next_seq: i64 = sqlx::query_scalar(
            r#"
            SELECT COALESCE(MAX(seq), 0) + 1
            FROM agent_comms_messages
            WHERE org_id = $1 AND room_id = $2
            "#,
        )
        .bind(input.org_id.as_str())
        .bind(input.room_id.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let mentions_json =
            serde_json::to_value(&input.mentioned_agent_ids).map_err(|_| OwnerError::Internal)?;

        let msg_row = sqlx::query(
            r#"
            INSERT INTO agent_comms_messages (
                id, org_id, room_id, seq, sender_kind, sender_agent_id, turn_id,
                content, mentioned_agent_ids, model, tool_summary_json, created_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
            RETURNING
                id, org_id, room_id, seq, sender_kind, sender_agent_id, turn_id,
                content, mentioned_agent_ids, model, tool_summary_json, created_at
            "#,
        )
        .bind(input.id.as_str())
        .bind(input.org_id.as_str())
        .bind(input.room_id.as_str())
        .bind(next_seq)
        .bind(input.sender_kind.as_str())
        .bind(input.sender_agent_id.as_ref().map(AgentId::as_str))
        .bind(input.turn_id.as_ref().map(RoomTurnId::as_str))
        .bind(&input.content)
        .bind(sqlx::types::Json(mentions_json))
        .bind(input.model.as_deref())
        .bind(input.tool_summary_json.as_ref().map(sqlx::types::Json))
        .bind(now)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        let mut enqueued = Vec::with_capacity(turns.len());
        for t in turns {
            // Deduplicate queued turns per (room_id, target_agent_id) under the room row lock so
            // repeated mentions do not double-enqueue or double-charge turn_limit while a turn is
            // already queued. A Running turn with no Queued turn still allows 1 follow-up.
            let already_queued = sqlx::query(
                r#"
                SELECT 1
                FROM agent_comms_turns
                WHERE org_id = $1
                  AND room_id = $2
                  AND target_agent_id = $3
                  AND status = 'queued'
                LIMIT 1
                "#,
            )
            .bind(t.org_id.as_str())
            .bind(t.room_id.as_str())
            .bind(t.target_agent_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            if already_queued.is_some() {
                continue;
            }
            let t_row = sqlx::query(
                r#"
                INSERT INTO agent_comms_turns (
                    id, org_id, room_id, target_agent_id, triggered_by_message_id,
                    status, error_message, created_at, started_at, completed_at, leased_until
                )
                VALUES ($1, $2, $3, $4, $5, 'queued', NULL, $6, NULL, NULL, NULL)
                RETURNING
                    id, org_id, room_id, target_agent_id, triggered_by_message_id,
                    status, error_message, created_at, started_at, completed_at, leased_until
                "#,
            )
            .bind(t.id.as_str())
            .bind(t.org_id.as_str())
            .bind(t.room_id.as_str())
            .bind(t.target_agent_id.as_str())
            .bind(t.triggered_by_message_id.as_str())
            .bind(now)
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;
            enqueued.push(map_comms_turn_row(&t_row).map_err(map_db_err)?);
        }

        let updated_room_row = sqlx::query(
            r#"
            UPDATE agent_comms_rooms
            SET status = $3,
                pause_reason = $4,
                escalation_card_id = $5,
                turn_limit = $6,
                updated_at = GREATEST(updated_at + interval '1 microsecond', $7)
            WHERE org_id = $1 AND id = $2
            RETURNING
                id, org_id, title, topic, kind, status, pause_reason,
                created_by_agent_id, created_by_owner, parent_chat_session_id,
                product_id, project_id, ticket_id, turn_count, turn_limit,
                escalation_card_id, created_at, updated_at, closed_at
            "#,
        )
        .bind(input.org_id.as_str())
        .bind(input.room_id.as_str())
        .bind(room.status.as_str())
        .bind(room.pause_reason.as_deref())
        .bind(room.escalation_card_id.as_ref().map(DecisionCardId::as_str))
        .bind(room.turn_limit)
        .bind(now)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        let updated_room = map_comms_room_row(&updated_room_row).map_err(map_db_err)?;
        let msg = map_comms_message_row(&msg_row).map_err(map_db_err)?;

        let materialized = super::backend::materialize_comms_delivery_events(
            &input.delivery_events,
            &updated_room,
            &msg,
            resumed_from_owner_input,
        );
        let mut persisted_events = Vec::with_capacity(materialized.len());
        if !materialized.is_empty() {
            let start_seq: i64 = sqlx::query_scalar(
                "SELECT COALESCE(MAX(seq), 0) + 1 FROM agent_comms_events WHERE org_id = $1 AND room_id = $2",
            )
            .bind(input.org_id.as_str())
            .bind(input.room_id.as_str())
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;

            for (next_event_seq, (ev_turn_id, event_type, payload_json)) in
                (start_seq..).zip(materialized)
            {
                let ev_row = sqlx::query(
                    r#"
                    INSERT INTO agent_comms_events (org_id, room_id, seq, turn_id, event_type, payload_json)
                    VALUES ($1, $2, $3, $4, $5, $6)
                    RETURNING org_id, room_id, seq, turn_id, event_type, payload_json, created_at
                    "#,
                )
                .bind(input.org_id.as_str())
                .bind(input.room_id.as_str())
                .bind(next_event_seq)
                .bind(ev_turn_id.as_ref().map(RoomTurnId::as_str))
                .bind(&event_type)
                .bind(sqlx::types::Json(&payload_json))
                .fetch_one(&mut *tx)
                .await
                .map_err(|e| map_db_err(map_write_error(e)))?;
                persisted_events.push(map_comms_event_row(&ev_row).map_err(map_db_err)?);
            }
        }

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(AppendCommsMessageResult {
            room: updated_room,
            message: msg,
            enqueued_turns: enqueued,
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
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;
        let now = Utc::now();
        let mut out = Vec::with_capacity(turns.len());
        for t in turns {
            let room_status: Option<String> = sqlx::query_scalar(
                "SELECT status FROM agent_comms_rooms WHERE org_id = $1 AND id = $2 FOR UPDATE",
            )
            .bind(t.org_id.as_str())
            .bind(t.room_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(e.into()))?;
            match room_status.as_deref() {
                None => return Err(OwnerError::NotFound("comms room not found")),
                Some("closed") => return Err(OwnerError::Conflict("comms room is closed")),
                _ => {}
            }
            let row = sqlx::query(
                r#"
                INSERT INTO agent_comms_turns (
                    id, org_id, room_id, target_agent_id, triggered_by_message_id,
                    status, error_message, created_at, started_at, completed_at, leased_until
                )
                VALUES ($1, $2, $3, $4, $5, 'queued', NULL, $6, NULL, NULL, NULL)
                RETURNING
                    id, org_id, room_id, target_agent_id, triggered_by_message_id,
                    status, error_message, created_at, started_at, completed_at, leased_until
                "#,
            )
            .bind(t.id.as_str())
            .bind(t.org_id.as_str())
            .bind(t.room_id.as_str())
            .bind(t.target_agent_id.as_str())
            .bind(t.triggered_by_message_id.as_str())
            .bind(now)
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;
            out.push(map_comms_turn_row(&row).map_err(map_db_err)?);
        }
        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(out)
    }

    async fn list_comms_turns(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<Vec<CommsTurnRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, room_id, target_agent_id, triggered_by_message_id,
                status, error_message, created_at, started_at, completed_at, leased_until
            FROM agent_comms_turns
            WHERE org_id = $1 AND room_id = $2
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;
        rows.iter()
            .map(map_comms_turn_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn list_active_comms_turns(&self) -> Result<Vec<CommsTurnRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, room_id, target_agent_id, triggered_by_message_id,
                status, error_message, created_at, started_at, completed_at, leased_until
            FROM agent_comms_turns
            WHERE status IN ('queued', 'running')
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;
        rows.iter()
            .map(map_comms_turn_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn list_active_comms_turns_with_context_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<ActiveCommsTurnContext>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                t.id, t.org_id, t.room_id, t.target_agent_id, t.triggered_by_message_id,
                t.status, t.error_message, t.created_at, t.started_at, t.completed_at, t.leased_until,
                r.title AS room_title,
                r.project_id AS room_project_id,
                r.ticket_id AS room_ticket_id
            FROM agent_comms_turns t
            INNER JOIN agent_comms_rooms r
                ON r.org_id = t.org_id AND r.id = t.room_id
            WHERE t.org_id = $1
              AND (t.status = 'running' OR (t.status = 'queued' AND r.status = 'active'))
            ORDER BY t.created_at ASC, t.id ASC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        rows.iter()
            .map(|row| -> Result<ActiveCommsTurnContext, DbError> {
                let turn = map_comms_turn_row(row)?;
                let room_title: String = row.try_get("room_title")?;
                let project_id = row
                    .try_get::<Option<String>, _>("room_project_id")?
                    .map(ProjectId::new)
                    .transpose()?;
                let ticket_id = row
                    .try_get::<Option<String>, _>("room_ticket_id")?
                    .map(TicketId::new)
                    .transpose()?;
                Ok(ActiveCommsTurnContext {
                    turn,
                    room_title,
                    project_id,
                    ticket_id,
                })
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn claim_next_queued_comms_turn_with_lease(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        lease: Option<ChronoDuration>,
    ) -> Result<ClaimNextCommsTurnResult, OwnerError> {
        let lease_owner = if lease.is_some() {
            self.ensure_lease_session().await?;
            Some(self.lease_owner)
        } else {
            None
        };
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let room_row = sqlx::query(
            r#"
            SELECT
                id, org_id, title, topic, kind, status, pause_reason,
                created_by_agent_id, created_by_owner, parent_chat_session_id,
                product_id, project_id, ticket_id, turn_count, turn_limit,
                escalation_card_id, created_at, updated_at, closed_at
            FROM agent_comms_rooms
            WHERE org_id = $1 AND id = $2
            FOR UPDATE
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let Some(room_row) = room_row else {
            return Ok(ClaimNextCommsTurnResult::NotActive);
        };
        let room = map_comms_room_row(&room_row).map_err(map_db_err)?;
        if room.status != CommsRoomStatus::Active {
            return Ok(ClaimNextCommsTurnResult::NotActive);
        }

        let has_running = sqlx::query(
            r#"
            SELECT 1
            FROM agent_comms_turns
            WHERE org_id = $1 AND room_id = $2 AND status = 'running'
            LIMIT 1
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        if has_running.is_some() {
            return Ok(ClaimNextCommsTurnResult::Empty);
        }

        let now = Utc::now();

        // Cancel any queued turns whose target agent is no longer a participant in the room.
        let cancelled_non_members = sqlx::query(
            r#"
            UPDATE agent_comms_turns t
            SET status = 'cancelled',
                error_message = 'Target agent is no longer a participant in this room',
                completed_at = $3
            WHERE t.org_id = $1
              AND t.room_id = $2
              AND t.status = 'queued'
              AND NOT EXISTS (
                  SELECT 1
                  FROM agent_comms_participants p
                  WHERE p.org_id = t.org_id
                    AND p.room_id = t.room_id
                    AND p.agent_id = t.target_agent_id
              )
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        let next_turn = sqlx::query(
            r#"
            SELECT id
            FROM agent_comms_turns
            WHERE org_id = $1 AND room_id = $2 AND status = 'queued'
            ORDER BY created_at ASC, id ASC
            LIMIT 1
            FOR UPDATE
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let Some(next_turn) = next_turn else {
            if cancelled_non_members.rows_affected() > 0 {
                sqlx::query(
                    r#"
                    UPDATE agent_comms_rooms
                    SET updated_at = GREATEST(updated_at + interval '1 microsecond', $3)
                    WHERE org_id = $1 AND id = $2
                    "#,
                )
                .bind(org_id.as_str())
                .bind(room_id.as_str())
                .bind(now)
                .execute(&mut *tx)
                .await
                .map_err(|e| map_db_err(map_write_error(e)))?;
                tx.commit().await.map_err(|e| map_db_err(e.into()))?;
            }
            return Ok(ClaimNextCommsTurnResult::Empty);
        };
        let next_turn_id: String = next_turn.try_get("id").map_err(|e| map_db_err(e.into()))?;

        if room.turn_count >= room.turn_limit {
            let reason = format!(
                "Turn limit reached ({} turns). Continue (+{} turns) or Close.",
                room.turn_limit, COMMS_ROOM_CONTINUE_TURN_INCREMENT
            );
            let paused_row = sqlx::query(
                r#"
                UPDATE agent_comms_rooms
                SET status = 'paused',
                    pause_reason = $3,
                    updated_at = GREATEST(updated_at + interval '1 microsecond', $4)
                WHERE org_id = $1 AND id = $2
                RETURNING
                    id, org_id, title, topic, kind, status, pause_reason,
                    created_by_agent_id, created_by_owner, parent_chat_session_id,
                    product_id, project_id, ticket_id, turn_count, turn_limit,
                    escalation_card_id, created_at, updated_at, closed_at
                "#,
            )
            .bind(org_id.as_str())
            .bind(room_id.as_str())
            .bind(&reason)
            .bind(now)
            .fetch_one(&mut *tx)
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;
            tx.commit().await.map_err(|e| map_db_err(e.into()))?;
            return Ok(ClaimNextCommsTurnResult::TurnLimitReached {
                room: map_comms_room_row(&paused_row).map_err(map_db_err)?,
            });
        }

        let updated_room_row = sqlx::query(
            r#"
            UPDATE agent_comms_rooms
            SET turn_count = turn_count + 1,
                updated_at = GREATEST(updated_at + interval '1 microsecond', $3)
            WHERE org_id = $1 AND id = $2
            RETURNING
                id, org_id, title, topic, kind, status, pause_reason,
                created_by_agent_id, created_by_owner, parent_chat_session_id,
                product_id, project_id, ticket_id, turn_count, turn_limit,
                escalation_card_id, created_at, updated_at, closed_at
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .bind(now)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        let claimed_turn_row = sqlx::query(
            r#"
            UPDATE agent_comms_turns
            SET status = 'running', started_at = clock_timestamp(),
                leased_until = clock_timestamp() + make_interval(secs => $4), lease_owner = $5
            WHERE org_id = $1 AND room_id = $2 AND id = $3
            RETURNING
                id, org_id, room_id, target_agent_id, triggered_by_message_id,
                status, error_message, created_at, started_at, completed_at, leased_until
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .bind(&next_turn_id)
        .bind(lease.map(|duration| duration.as_seconds_f64()))
        .bind(lease_owner)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(ClaimNextCommsTurnResult::Claimed {
            room: map_comms_room_row(&updated_room_row).map_err(map_db_err)?,
            turn: map_comms_turn_row(&claimed_turn_row).map_err(map_db_err)?,
        })
    }

    async fn requeue_claimed_comms_turn(
        &self,
        claim: &CommsTurnRecord,
    ) -> Result<bool, OwnerError> {
        // Lock the room before the turn as in claim, and refund exactly once.
        let result = sqlx::query(
            r#"
            WITH active AS (
                SELECT id FROM agent_comms_rooms
                WHERE org_id = $1 AND id = $2 AND status = 'active' FOR UPDATE
            ), requeued AS (
                UPDATE agent_comms_turns SET status = 'queued', started_at = NULL,
                    leased_until = NULL, lease_owner = NULL
                WHERE org_id = $1 AND room_id IN (SELECT id FROM active) AND id = $3
                  AND status = 'running' AND started_at = $4 AND lease_owner = $5
                RETURNING room_id
            )
            UPDATE agent_comms_rooms SET turn_count = turn_count - 1,
                updated_at = GREATEST(updated_at + interval '1 microsecond', clock_timestamp())
            WHERE org_id = $1 AND id IN (SELECT room_id FROM requeued)
            "#,
        )
        .bind(claim.org_id.as_str())
        .bind(claim.room_id.as_str())
        .bind(claim.id.as_str())
        .bind(claim.started_at)
        .bind(self.lease_owner)
        .execute(self.repos.pool())
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;
        Ok(result.rows_affected() == 1)
    }

    async fn transition_comms_turn(
        &self,
        input: &CompleteCommsTurnInput,
        only_if_orphaned: bool,
    ) -> Result<Option<(CommsTurnRecord, bool)>, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let now = Utc::now();
        let row = sqlx::query(
            r#"
            WITH existing AS (
                SELECT CASE WHEN NOT $7 THEN status IN ('queued', 'running')
                            WHEN status <> 'running' THEN FALSE
                            WHEN leased_until IS NULL OR leased_until <= clock_timestamp() THEN TRUE
                            WHEN lease_owner IS NOT NULL THEN pg_try_advisory_xact_lock_shared(lease_owner)
                            ELSE FALSE END AS transitioned
                FROM agent_comms_turns
                WHERE org_id = $1 AND room_id = $2 AND id = $3
                FOR UPDATE
            )
            UPDATE agent_comms_turns t
            SET
                status = CASE WHEN existing.transitioned THEN $4 ELSE t.status END,
                error_message = CASE WHEN existing.transitioned THEN $5 ELSE t.error_message END,
                completed_at = CASE WHEN existing.transitioned THEN $6 ELSE t.completed_at END,
                lease_owner = CASE WHEN existing.transitioned THEN NULL ELSE t.lease_owner END
            FROM existing
            WHERE t.org_id = $1 AND t.room_id = $2 AND t.id = $3
            RETURNING
                t.id, t.org_id, t.room_id, t.target_agent_id, t.triggered_by_message_id,
                t.status, t.error_message, t.created_at, t.started_at, t.completed_at,
                t.leased_until,
                existing.transitioned
            "#,
        )
        .bind(input.org_id.as_str())
        .bind(input.room_id.as_str())
        .bind(input.turn_id.as_str())
        .bind(input.status.as_str())
        .bind(input.error_message.as_deref())
        .bind(now)
        .bind(only_if_orphaned)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        let Some(row) = row else {
            return Ok(None);
        };
        let transitioned: bool = row
            .try_get("transitioned")
            .map_err(|e| map_db_err(e.into()))?;
        if transitioned {
            sqlx::query(
                r#"
                UPDATE agent_comms_rooms
                SET updated_at = GREATEST(updated_at + interval '1 microsecond', $3)
                WHERE org_id = $1 AND id = $2
                "#,
            )
            .bind(input.org_id.as_str())
            .bind(input.room_id.as_str())
            .bind(now)
            .execute(&mut *tx)
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;
        }

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(Some((
            map_comms_turn_row(&row).map_err(map_db_err)?,
            transitioned,
        )))
    }

    async fn renew_comms_turn_lease(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: &RoomTurnId,
        lease: ChronoDuration,
    ) -> Result<bool, OwnerError> {
        let lock = self.ensure_lease_session().await?;
        let renewed = sqlx::query_scalar(
            "WITH locked AS (
                SELECT t.id, t.leased_until, t.lease_owner FROM agent_comms_turns t
                JOIN agent_comms_rooms r ON r.org_id = t.org_id AND r.id = t.room_id
                WHERE t.org_id = $1 AND t.room_id = $2 AND t.id = $3 AND t.status = 'running'
                  AND r.status = 'active' AND (t.lease_owner IS NULL OR t.lease_owner = $5)
                FOR UPDATE OF t
             ), live AS (
                SELECT id, lease_owner FROM locked
                WHERE leased_until IS NULL OR leased_until > clock_timestamp()
             ), renewed AS (
                UPDATE agent_comms_turns t
                SET leased_until = GREATEST(t.leased_until, clock_timestamp() + make_interval(secs => $4))
                FROM live WHERE t.id = live.id AND
                    (live.lease_owner IS NULL OR NOT pg_try_advisory_xact_lock_shared(live.lease_owner))
                RETURNING t.id
             )
             SELECT EXISTS (SELECT FROM renewed) FROM live",
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .bind(turn_id.as_str())
        .bind(lease.as_seconds_f64())
        .bind(self.lease_owner)
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;
        lock.check(renewed)
    }

    async fn fail_stale_running_comms_turn_if_expired(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: &RoomTurnId,
        _now: DateTime<Utc>,
        default_timeout_grace: ChronoDuration,
        error_message: &str,
    ) -> Result<bool, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let res = sqlx::query(
            r#"
            UPDATE agent_comms_turns
            SET status = 'failed',
                error_message = $5, lease_owner = NULL,
                completed_at = clock_timestamp()
            WHERE org_id = $1
              AND room_id = $2
              AND id = $3
              AND status = 'running'
              AND COALESCE(started_at, created_at) + make_interval(secs => $4) <= clock_timestamp()
              AND (leased_until IS NULL OR leased_until <= clock_timestamp())
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .bind(turn_id.as_str())
        .bind(default_timeout_grace.as_seconds_f64())
        .bind(error_message)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        let transitioned = res.rows_affected() > 0;
        if transitioned {
            sqlx::query(
                r#"
                UPDATE agent_comms_rooms
                SET updated_at = GREATEST(updated_at + interval '1 microsecond', clock_timestamp())
                WHERE org_id = $1 AND id = $2
                "#,
            )
            .bind(org_id.as_str())
            .bind(room_id.as_str())
            .execute(&mut *tx)
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;
        }

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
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
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let existing = sqlx::query(
            "SELECT status FROM agent_comms_rooms WHERE org_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let Some(existing) = existing else {
            return Ok(None);
        };
        let cur: String = existing
            .try_get("status")
            .map_err(|e| map_db_err(e.into()))?;
        if cur == "closed" {
            return Err(OwnerError::Conflict("closed room cannot be paused"));
        }

        let row = sqlx::query(
            r#"
            UPDATE agent_comms_rooms
            SET
                status = $3,
                pause_reason = $4,
                escalation_card_id = COALESCE($5, escalation_card_id),
                updated_at = GREATEST(updated_at + interval '1 microsecond', NOW())
            WHERE org_id = $1 AND id = $2
            RETURNING
                id, org_id, title, topic, kind, status, pause_reason,
                created_by_agent_id, created_by_owner, parent_chat_session_id,
                product_id, project_id, ticket_id, turn_count, turn_limit,
                escalation_card_id, created_at, updated_at, closed_at
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .bind(status.as_str())
        .bind(pause_reason)
        .bind(escalation_card_id.map(DecisionCardId::as_str))
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(Some(map_comms_room_row(&row).map_err(map_db_err)?))
    }

    async fn escalate_comms_room(
        &self,
        input: &EscalateCommsRoomInput,
    ) -> Result<EscalateCommsRoomResult, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let room_row = sqlx::query(
            r#"
            SELECT
                id, org_id, title, topic, kind, status, pause_reason,
                created_by_agent_id, created_by_owner, parent_chat_session_id,
                product_id, project_id, ticket_id, turn_count, turn_limit,
                escalation_card_id, created_at, updated_at, closed_at
            FROM agent_comms_rooms
            WHERE org_id = $1 AND id = $2
            FOR UPDATE
            "#,
        )
        .bind(input.org_id.as_str())
        .bind(input.room_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let Some(room_row) = room_row else {
            return Err(OwnerError::NotFound("comms room not found"));
        };
        let room = map_comms_room_row(&room_row).map_err(map_db_err)?;
        match room.status {
            CommsRoomStatus::Closed => {
                return Err(OwnerError::Conflict("cannot escalate a closed room"));
            }
            CommsRoomStatus::Paused => {
                return Err(OwnerError::Conflict("cannot escalate a paused room"));
            }
            CommsRoomStatus::NeedsOwnerInput => {
                let card_id = room.escalation_card_id.clone();
                tx.commit().await.map_err(|e| map_db_err(e.into()))?;
                return Ok(EscalateCommsRoomResult {
                    room,
                    escalation_card_id: card_id,
                    already_escalated: true,
                });
            }
            CommsRoomStatus::Active => {}
        }

        let mut created_card_id = None;
        if let Some(ref card) = input.decision_card {
            let payload = serde_json::to_value(card.kind()).map_err(|_| OwnerError::Internal)?;
            let resolution = card
                .resolution()
                .map(serde_json::to_value)
                .transpose()
                .map_err(|_| OwnerError::Internal)?;
            let resolved_at: Option<DateTime<Utc>> = resolution.as_ref().map(|_| Utc::now());

            let Some(product_record) = crate::db::policy::lock_product_for_share_in_tx(
                &mut tx,
                card.org_id(),
                card.product_id(),
            )
            .await
            .map_err(map_db_err)?
            else {
                return Err(OwnerError::NotFound("product not found in organization"));
            };
            if product_record.product.status().is_archived() {
                return Err(OwnerError::Conflict(
                    "cannot create decision cards under an archived product",
                ));
            }

            sqlx::query(
                r#"
                INSERT INTO decision_cards (
                    id,
                    org_id,
                    product_id,
                    project_id,
                    ticket_id,
                    requested_by,
                    title,
                    card_kind,
                    payload,
                    resolution,
                    resolved_at,
                    inbox_metadata
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12)
                "#,
            )
            .bind(card.id().as_str())
            .bind(card.org_id().as_str())
            .bind(card.product_id().as_str())
            .bind(card.project_id().map(ProjectId::as_str))
            .bind(card.ticket_id().map(TicketId::as_str))
            .bind(card.requested_by().map(AgentId::as_str))
            .bind(card.title())
            .bind(card_kind_str(card.kind()))
            .bind(sqlx::types::Json(payload))
            .bind(resolution.map(sqlx::types::Json))
            .bind(resolved_at)
            .bind(sqlx::types::Json(&input.inbox_metadata))
            .execute(&mut *tx)
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;

            created_card_id = Some(card.id().clone());
        }

        let updated_row = sqlx::query(
            r#"
            UPDATE agent_comms_rooms
            SET
                status = 'needs_owner_input',
                pause_reason = $3,
                escalation_card_id = COALESCE($4, escalation_card_id),
                updated_at = GREATEST(updated_at + interval '1 microsecond', NOW())
            WHERE org_id = $1 AND id = $2
            RETURNING
                id, org_id, title, topic, kind, status, pause_reason,
                created_by_agent_id, created_by_owner, parent_chat_session_id,
                product_id, project_id, ticket_id, turn_count, turn_limit,
                escalation_card_id, created_at, updated_at, closed_at
            "#,
        )
        .bind(input.org_id.as_str())
        .bind(input.room_id.as_str())
        .bind(&input.pause_reason)
        .bind(created_card_id.as_ref().map(DecisionCardId::as_str))
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        sqlx::query(
            r#"
            UPDATE agent_comms_turns
            SET status = 'cancelled',
                error_message = 'Cancelled because room escalated to owner',
                completed_at = NOW()
            WHERE org_id = $1 AND room_id = $2 AND status = 'queued'
            "#,
        )
        .bind(input.org_id.as_str())
        .bind(input.room_id.as_str())
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        let updated_room = map_comms_room_row(&updated_row).map_err(map_db_err)?;
        let final_card_id = updated_room.escalation_card_id.clone();
        Ok(EscalateCommsRoomResult {
            room: updated_room,
            escalation_card_id: final_card_id,
            already_escalated: false,
        })
    }

    async fn revert_comms_room_direct_escalation(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<bool, OwnerError> {
        let res = sqlx::query(
            r#"
            UPDATE agent_comms_rooms
            SET status = 'active',
                pause_reason = NULL,
                updated_at = GREATEST(updated_at + interval '1 microsecond', NOW())
            WHERE org_id = $1
              AND id = $2
              AND status = 'needs_owner_input'
              AND escalation_card_id IS NULL
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .execute(self.repos.pool())
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;
        Ok(res.rows_affected() > 0)
    }

    async fn continue_comms_room(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        extend_by: i32,
    ) -> Result<Option<CommsRoomRecord>, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let existing = sqlx::query(
            "SELECT status, turn_count, turn_limit FROM agent_comms_rooms WHERE org_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let Some(existing) = existing else {
            return Ok(None);
        };
        let cur: String = existing
            .try_get("status")
            .map_err(|e| map_db_err(e.into()))?;
        if cur == "closed" {
            return Err(OwnerError::Conflict("closed room cannot be continued"));
        }
        let turn_count: i32 = existing
            .try_get("turn_count")
            .map_err(|e| map_db_err(e.into()))?;
        let turn_limit: i32 = existing
            .try_get("turn_limit")
            .map_err(|e| map_db_err(e.into()))?;

        let turn_limit = extend_turn_limit_if_exhausted(turn_count, turn_limit, extend_by)?;

        let row = sqlx::query(
            r#"
            UPDATE agent_comms_rooms
            SET status = 'active',
                pause_reason = NULL,
                escalation_card_id = NULL,
                turn_limit = $3,
                updated_at = GREATEST(updated_at + interval '1 microsecond', NOW())
            WHERE org_id = $1 AND id = $2
            RETURNING
                id, org_id, title, topic, kind, status, pause_reason,
                created_by_agent_id, created_by_owner, parent_chat_session_id,
                product_id, project_id, ticket_id, turn_count, turn_limit,
                escalation_card_id, created_at, updated_at, closed_at
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .bind(turn_limit)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(Some(map_comms_room_row(&row).map_err(map_db_err)?))
    }

    async fn close_comms_room(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<Option<CloseCommsRoomResult>, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let existing = sqlx::query(
            "SELECT status, escalation_card_id FROM agent_comms_rooms WHERE org_id = $1 AND id = $2 FOR UPDATE",
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        let Some(existing) = existing else {
            return Ok(None);
        };
        let prev_status: String = existing
            .try_get("status")
            .map_err(|e| map_db_err(e.into()))?;
        let prev_escalation_card_id: Option<String> = existing
            .try_get("escalation_card_id")
            .map_err(|e| map_db_err(e.into()))?;
        let transitioned_to_closed = prev_status != "closed";

        let now = Utc::now();
        let row = sqlx::query(
            r#"
            UPDATE agent_comms_rooms
            SET
                status = 'closed',
                pause_reason = NULL,
                escalation_card_id = NULL,
                closed_at = COALESCE(closed_at, $3),
                updated_at = GREATEST(updated_at + interval '1 microsecond', $3)
            WHERE org_id = $1 AND id = $2
            RETURNING
                id, org_id, title, topic, kind, status, pause_reason,
                created_by_agent_id, created_by_owner, parent_chat_session_id,
                product_id, project_id, ticket_id, turn_count, turn_limit,
                escalation_card_id, created_at, updated_at, closed_at
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .bind(now)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        let res = sqlx::query(
            r#"
            UPDATE agent_comms_turns
            SET status = 'cancelled', error_message = 'Room closed', completed_at = $3
            WHERE org_id = $1 AND room_id = $2 AND status = 'queued'
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .bind(now)
        .execute(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        let dismissed_rows = sqlx::query(
            r#"
            UPDATE agent_questions
            SET
                status = 'dismissed',
                answered_at = $3,
                updated_at = GREATEST(updated_at + interval '1 microsecond', $3)
            WHERE org_id = $1
              AND comms_room_id = $2
              AND status = 'pending'
            RETURNING
                id, org_id, source_kind, chat_session_id, comms_room_id, comms_room_title,
                turn_id, escalation_card_id, asked_by_agent_id, asked_by_agent_name,
                title, context, questions_json, status, answers_json, answer_note,
                answered_at, created_at, updated_at
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .bind(now)
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        let mut dismissed_questions = dismissed_rows
            .iter()
            .map(map_agent_question_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)?;
        dismissed_questions.sort_by(|a, b| {
            a.created_at
                .cmp(&b.created_at)
                .then_with(|| a.id.cmp(&b.id))
        });

        let mut linked_card_ids: BTreeSet<String> = BTreeSet::new();
        if let Some(card_id) = prev_escalation_card_id {
            linked_card_ids.insert(card_id);
        }
        for q in &dismissed_questions {
            if let Some(ref card_id) = q.escalation_card_id {
                linked_card_ids.insert(card_id.as_str().to_string());
            }
        }
        if !linked_card_ids.is_empty() {
            let room_closed_resolution = DecisionResolutionRecord {
                resolution: DecisionResolution::Superseded {
                    reason: "Room closed".to_string(),
                },
                resolved_by: Some(
                    DecisionActor::operator("system").map_err(|_| OwnerError::Internal)?,
                ),
            };
            let resolution_json =
                serde_json::to_value(&room_closed_resolution).map_err(|_| OwnerError::Internal)?;
            for card_id in linked_card_ids {
                sqlx::query(
                    r#"
                    UPDATE decision_cards
                    SET
                        resolution = $3,
                        resolved_at = $4,
                        inbox_metadata = COALESCE(inbox_metadata, '{}'::jsonb)
                            || jsonb_build_object('resolution_note', 'Room closed'),
                        updated_at = $4
                    WHERE org_id = $1
                      AND id = $2
                      AND resolution IS NULL
                      AND COALESCE((payload ->> 'is_unknown_outcome_hold')::BOOLEAN, FALSE) = FALSE
                    "#,
                )
                .bind(org_id.as_str())
                .bind(&card_id)
                .bind(sqlx::types::Json(&resolution_json))
                .bind(now)
                .execute(&mut *tx)
                .await
                .map_err(|e| map_db_err(map_write_error(e)))?;
            }
        }

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        Ok(Some(CloseCommsRoomResult {
            room: map_comms_room_row(&row).map_err(map_db_err)?,
            cancelled_queued_turns: res.rows_affected(),
            transitioned_to_closed,
            dismissed_questions,
        }))
    }

    async fn append_comms_event(
        &self,
        input: &AppendCommsEventInput,
    ) -> Result<CommsEventRecord, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let room_exists = sqlx::query(
            "SELECT 1 FROM agent_comms_rooms WHERE org_id = $1 AND id = $2 FOR NO KEY UPDATE",
        )
        .bind(input.org_id.as_str())
        .bind(input.room_id.as_str())
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        if room_exists.is_none() {
            return Err(OwnerError::NotFound("comms room not found"));
        }

        let next_seq: i64 = sqlx::query_scalar(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM agent_comms_events WHERE org_id = $1 AND room_id = $2",
        )
        .bind(input.org_id.as_str())
        .bind(input.room_id.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let row = sqlx::query(
            r#"
            INSERT INTO agent_comms_events (org_id, room_id, seq, turn_id, event_type, payload_json)
            VALUES ($1, $2, $3, $4, $5, $6)
            RETURNING org_id, room_id, seq, turn_id, event_type, payload_json, created_at
            "#,
        )
        .bind(input.org_id.as_str())
        .bind(input.room_id.as_str())
        .bind(next_seq)
        .bind(input.turn_id.as_ref().map(RoomTurnId::as_str))
        .bind(&input.event_type)
        .bind(sqlx::types::Json(&input.payload_json))
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        tx.commit().await.map_err(|e| map_db_err(e.into()))?;
        map_comms_event_row(&row).map_err(map_db_err)
    }

    async fn list_comms_events(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        since_seq: i64,
    ) -> Result<Vec<CommsEventRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT org_id, room_id, seq, turn_id, event_type, payload_json, created_at
            FROM agent_comms_events
            WHERE org_id = $1 AND room_id = $2 AND seq > $3
            ORDER BY seq ASC
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .bind(since_seq)
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;
        rows.iter()
            .map(map_comms_event_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn list_comms_events_filtered(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        since_seq: i64,
        exclude_historical_deltas: bool,
        limit: usize,
    ) -> Result<Vec<CommsEventRecord>, OwnerError> {
        if !exclude_historical_deltas && limit == 0 {
            return Ok(Vec::new());
        }
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        let rows = if exclude_historical_deltas {
            sqlx::query(
                r#"
                SELECT org_id, room_id, seq, turn_id, event_type, payload_json, created_at
                FROM (
                    (
                        SELECT e.org_id, e.room_id, e.seq, e.turn_id, e.event_type, e.payload_json, e.created_at
                        FROM agent_comms_events e
                        WHERE e.org_id = $1
                          AND e.room_id = $2
                          AND e.seq > $3
                          AND e.event_type <> 'delta_text'
                        ORDER BY e.seq DESC
                        LIMIT $4
                    )
                    UNION ALL
                    (
                        SELECT e.org_id, e.room_id, e.seq, e.turn_id, e.event_type, e.payload_json, e.created_at
                        FROM agent_comms_events e
                        INNER JOIN agent_comms_turns t
                          ON t.org_id = e.org_id AND t.room_id = e.room_id AND t.id = e.turn_id
                        WHERE e.org_id = $1
                          AND e.room_id = $2
                          AND e.seq > $3
                          AND e.event_type = 'delta_text'
                          AND t.status IN ('queued', 'running')
                    )
                ) combined
                ORDER BY seq ASC
                "#,
            )
            .bind(org_id.as_str())
            .bind(room_id.as_str())
            .bind(since_seq)
            .bind(limit_i64)
            .fetch_all(self.repos.pool())
            .await
            .map_err(|e| map_db_err(e.into()))?
        } else {
            sqlx::query(
                r#"
                SELECT org_id, room_id, seq, turn_id, event_type, payload_json, created_at
                FROM (
                    SELECT org_id, room_id, seq, turn_id, event_type, payload_json, created_at
                    FROM agent_comms_events
                    WHERE org_id = $1 AND room_id = $2 AND seq > $3
                    ORDER BY seq DESC
                    LIMIT $4
                ) tail
                ORDER BY seq ASC
                "#,
            )
            .bind(org_id.as_str())
            .bind(room_id.as_str())
            .bind(since_seq)
            .bind(limit_i64)
            .fetch_all(self.repos.pool())
            .await
            .map_err(|e| map_db_err(e.into()))?
        };
        rows.iter()
            .map(map_comms_event_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn list_comms_turn_events_by_type(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: &RoomTurnId,
        event_type: &str,
    ) -> Result<Vec<CommsEventRecord>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT org_id, room_id, seq, turn_id, event_type, payload_json, created_at
            FROM agent_comms_events
            WHERE org_id = $1 AND room_id = $2 AND turn_id = $3 AND event_type = $4
            ORDER BY seq ASC
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .bind(turn_id.as_str())
        .bind(event_type)
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;
        rows.iter()
            .map(map_comms_event_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn get_latest_comms_approval_resolved_event(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        card_id: &DecisionCardId,
    ) -> Result<Option<CommsEventRecord>, OwnerError> {
        let row = sqlx::query(
            r#"
            SELECT org_id, room_id, seq, turn_id, event_type, payload_json, created_at
            FROM agent_comms_events
            WHERE org_id = $1
              AND room_id = $2
              AND event_type = 'approval_resolved'
              AND payload_json->>'decision_card_id' = $3
            ORDER BY seq DESC
            LIMIT 1
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .bind(card_id.as_str())
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;
        row.as_ref()
            .map(map_comms_event_row)
            .transpose()
            .map_err(map_db_err)
    }

    async fn list_pending_comms_approval_counts_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<HashMap<RoomId, u32>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                req.room_id,
                COUNT(DISTINCT (req.payload_json->>'decision_card_id'))::BIGINT AS pending_count
            FROM agent_comms_events req
            INNER JOIN agent_comms_rooms r
                ON r.org_id = req.org_id
               AND r.id = req.room_id
               AND r.status <> 'closed'
            LEFT JOIN agent_comms_turns t
                ON t.org_id = req.org_id
               AND t.room_id = req.room_id
               AND t.id = req.turn_id
            WHERE req.org_id = $1
              AND req.event_type = 'approval_requested'
              AND jsonb_typeof(req.payload_json->'decision_card_id') = 'string'
              AND btrim(req.payload_json->>'decision_card_id') <> ''
              AND (req.turn_id IS NULL OR t.status IN ('queued', 'running'))
              AND NOT EXISTS (
                  SELECT 1
                  FROM agent_comms_events res
                  WHERE res.org_id = req.org_id
                    AND res.room_id = req.room_id
                    AND res.event_type = 'approval_resolved'
                    AND res.payload_json->>'decision_card_id' = req.payload_json->>'decision_card_id'
              )
            GROUP BY req.room_id
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        let mut counts = HashMap::with_capacity(rows.len());
        for row in rows {
            let room_id_raw: String = row.try_get("room_id").map_err(|e| map_db_err(e.into()))?;
            let pending_raw: i64 = row
                .try_get("pending_count")
                .map_err(|e| map_db_err(e.into()))?;
            let room_id = RoomId::new(room_id_raw).map_err(|e| map_db_err(e.into()))?;
            let count = u32::try_from(pending_raw.max(0)).unwrap_or(u32::MAX);
            if count > 0 {
                counts.insert(room_id, count);
            }
        }
        Ok(counts)
    }

    async fn count_pending_comms_approvals_for_room(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
    ) -> Result<u32, OwnerError> {
        let pending_raw: i64 = sqlx::query_scalar(
            r#"
            SELECT
                COUNT(DISTINCT (req.payload_json->>'decision_card_id'))::BIGINT
            FROM agent_comms_events req
            INNER JOIN agent_comms_rooms r
                ON r.org_id = req.org_id
               AND r.id = req.room_id
               AND r.status <> 'closed'
            LEFT JOIN agent_comms_turns t
                ON t.org_id = req.org_id
               AND t.room_id = req.room_id
               AND t.id = req.turn_id
            WHERE req.org_id = $1
              AND req.room_id = $2
              AND req.event_type = 'approval_requested'
              AND jsonb_typeof(req.payload_json->'decision_card_id') = 'string'
              AND btrim(req.payload_json->>'decision_card_id') <> ''
              AND (req.turn_id IS NULL OR t.status IN ('queued', 'running'))
              AND NOT EXISTS (
                  SELECT 1
                  FROM agent_comms_events res
                  WHERE res.org_id = req.org_id
                    AND res.room_id = req.room_id
                    AND res.event_type = 'approval_resolved'
                    AND res.payload_json->>'decision_card_id' = req.payload_json->>'decision_card_id'
              )
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .fetch_one(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;
        Ok(u32::try_from(pending_raw.max(0)).unwrap_or(u32::MAX))
    }

    async fn has_comms_turn_room_action_event(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: &RoomTurnId,
    ) -> Result<bool, OwnerError> {
        sqlx::query_scalar(
            r#"
            SELECT EXISTS (
                SELECT 1
                FROM agent_comms_events
                WHERE org_id = $1
                  AND room_id = $2
                  AND turn_id = $3
                  AND event_type IN ('participant_invited', 'room_escalated', 'room_closed', 'question_requested')
            )
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .bind(turn_id.as_str())
        .fetch_one(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))
    }

    async fn prune_comms_turn_deltas(
        &self,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: &RoomTurnId,
    ) -> Result<u64, OwnerError> {
        let res = sqlx::query(
            r#"
            DELETE FROM agent_comms_events
            WHERE org_id = $1
              AND room_id = $2
              AND turn_id = $3
              AND event_type = 'delta_text'
            "#,
        )
        .bind(org_id.as_str())
        .bind(room_id.as_str())
        .bind(turn_id.as_str())
        .execute(self.repos.pool())
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;
        Ok(res.rows_affected())
    }

    async fn create_agent_question(
        &self,
        req: CreateAgentQuestionRecord,
    ) -> Result<AgentQuestionItem, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        if req.source_kind == AgentQuestionSourceKind::Comms
            && let Some(ref room_id) = req.comms_room_id
        {
            let room_row = sqlx::query(
                "SELECT status FROM agent_comms_rooms WHERE org_id = $1 AND id = $2 FOR UPDATE",
            )
            .bind(req.org_id.as_str())
            .bind(room_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;
            let Some(room_row) = room_row else {
                return Err(OwnerError::NotFound("comms room not found"));
            };
            let status_raw: String = room_row
                .try_get("status")
                .map_err(|e| map_db_err(e.into()))?;
            if status_raw == "closed" {
                return Err(OwnerError::Conflict(COMMS_ERR_ROOM_CLOSED));
            }
        }

        // Insert into `agent_questions` BEFORE locking `decision_cards` so every transaction
        // preserves the global lock order (`agent_comms_rooms -> agent_questions ->
        // decision_cards -> tickets -> execution_runs -> pending_questions`). Because
        // `escalation_card_id` has no FK to `decision_cards`, returning `NotFound` or `Conflict`
        // below rolls back the transaction and cleanly undoes the insert.
        let questions_json =
            serde_json::to_value(&req.questions).map_err(|_| OwnerError::Internal)?;
        let row = sqlx::query(
            r#"
            INSERT INTO agent_questions (
                id,
                org_id,
                source_kind,
                chat_session_id,
                comms_room_id,
                comms_room_title,
                turn_id,
                escalation_card_id,
                asked_by_agent_id,
                asked_by_agent_name,
                title,
                context,
                questions_json,
                status
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, 'pending')
            RETURNING
                id, org_id, source_kind, chat_session_id, comms_room_id, comms_room_title,
                turn_id, escalation_card_id, asked_by_agent_id, asked_by_agent_name,
                title, context, questions_json, status, answers_json, answer_note,
                answered_at, created_at, updated_at
            "#,
        )
        .bind(&req.id)
        .bind(req.org_id.as_str())
        .bind(req.source_kind.as_str())
        .bind(req.chat_session_id.as_ref().map(ChatSessionId::as_str))
        .bind(req.comms_room_id.as_ref().map(RoomId::as_str))
        .bind(req.comms_room_title.as_deref())
        .bind(req.turn_id.as_deref())
        .bind(req.escalation_card_id.as_ref().map(DecisionCardId::as_str))
        .bind(req.asked_by_agent_id.as_str())
        .bind(&req.asked_by_agent_name)
        .bind(&req.title)
        .bind(req.context.as_deref())
        .bind(questions_json)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        if let Some(ref card_id) = req.escalation_card_id {
            let card_row = sqlx::query(
                "SELECT resolution IS NULL AS is_pending FROM decision_cards WHERE org_id = $1 AND id = $2 FOR SHARE",
            )
            .bind(req.org_id.as_str())
            .bind(card_id.as_str())
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;
            let Some(card_row) = card_row else {
                return Err(OwnerError::NotFound(
                    "linked escalation decision card not found",
                ));
            };
            let is_pending: bool = card_row
                .try_get("is_pending")
                .map_err(|e| map_db_err(e.into()))?;
            if !is_pending {
                return Err(OwnerError::Conflict(
                    "linked escalation decision card is already resolved",
                ));
            }
        }

        tx.commit()
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;
        map_agent_question_row(&row).map_err(map_db_err)
    }

    async fn get_agent_question(
        &self,
        org_id: &OrgId,
        question_id: &str,
    ) -> Result<Option<AgentQuestionItem>, OwnerError> {
        let row = sqlx::query(
            r#"
            SELECT
                id, org_id, source_kind, chat_session_id, comms_room_id, comms_room_title,
                turn_id, escalation_card_id, asked_by_agent_id, asked_by_agent_name,
                title, context, questions_json, status, answers_json, answer_note,
                answered_at, created_at, updated_at
            FROM agent_questions
            WHERE org_id = $1 AND id = $2
            "#,
        )
        .bind(org_id.as_str())
        .bind(question_id)
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        row.as_ref()
            .map(map_agent_question_row)
            .transpose()
            .map_err(map_db_err)
    }

    async fn list_agent_questions_for_chat(
        &self,
        org_id: &OrgId,
        chat_session_id: &ChatSessionId,
    ) -> Result<Vec<AgentQuestionItem>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, source_kind, chat_session_id, comms_room_id, comms_room_title,
                turn_id, escalation_card_id, asked_by_agent_id, asked_by_agent_name,
                title, context, questions_json, status, answers_json, answer_note,
                answered_at, created_at, updated_at
            FROM agent_questions
            WHERE org_id = $1 AND chat_session_id = $2
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(org_id.as_str())
        .bind(chat_session_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        rows.iter()
            .map(map_agent_question_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn list_agent_questions_for_room(
        &self,
        org_id: &OrgId,
        comms_room_id: &RoomId,
    ) -> Result<Vec<AgentQuestionItem>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, source_kind, chat_session_id, comms_room_id, comms_room_title,
                turn_id, escalation_card_id, asked_by_agent_id, asked_by_agent_name,
                title, context, questions_json, status, answers_json, answer_note,
                answered_at, created_at, updated_at
            FROM agent_questions
            WHERE org_id = $1 AND comms_room_id = $2
            ORDER BY created_at ASC, id ASC
            "#,
        )
        .bind(org_id.as_str())
        .bind(comms_room_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        rows.iter()
            .map(map_agent_question_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn list_pending_agent_questions_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<AgentQuestionItem>, OwnerError> {
        let rows = sqlx::query(
            r#"
            SELECT
                id, org_id, source_kind, chat_session_id, comms_room_id, comms_room_title,
                turn_id, escalation_card_id, asked_by_agent_id, asked_by_agent_name,
                title, context, questions_json, status, answers_json, answer_note,
                answered_at, created_at, updated_at
            FROM agent_questions
            WHERE org_id = $1 AND status = 'pending'
            ORDER BY created_at DESC, id DESC
            "#,
        )
        .bind(org_id.as_str())
        .fetch_all(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        rows.iter()
            .map(map_agent_question_row)
            .collect::<Result<Vec<_>, _>>()
            .map_err(map_db_err)
    }

    async fn find_agent_question_by_escalation_card(
        &self,
        org_id: &OrgId,
        escalation_card_id: &DecisionCardId,
    ) -> Result<Option<AgentQuestionItem>, OwnerError> {
        let row = sqlx::query(
            r#"
            SELECT
                id, org_id, source_kind, chat_session_id, comms_room_id, comms_room_title,
                turn_id, escalation_card_id, asked_by_agent_id, asked_by_agent_name,
                title, context, questions_json, status, answers_json, answer_note,
                answered_at, created_at, updated_at
            FROM agent_questions
            WHERE org_id = $1 AND escalation_card_id = $2
            ORDER BY created_at DESC
            LIMIT 1
            "#,
        )
        .bind(org_id.as_str())
        .bind(escalation_card_id.as_str())
        .fetch_optional(self.repos.pool())
        .await
        .map_err(|e| map_db_err(e.into()))?;

        row.as_ref()
            .map(map_agent_question_row)
            .transpose()
            .map_err(map_db_err)
    }

    async fn answer_agent_question_atomic(
        &self,
        org_id: &OrgId,
        question_id: &str,
        answers: Vec<AgentQuestionAnswer>,
        note: Option<String>,
        answered_by_user_id: &str,
        linked_card: Option<&LinkedEscalationCardResolution>,
    ) -> Result<Option<AgentQuestionItem>, OwnerError> {
        let answers_json = serde_json::to_value(&answers).map_err(|_| OwnerError::Internal)?;
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Read immutable target columns (no row lock) so we lock `agent_comms_rooms` FIRST
        // before modifying `agent_questions` or `decision_cards` (preserving global lock order:
        // `agent_comms_rooms -> agent_questions -> decision_cards`).
        let meta_row = sqlx::query(
            "SELECT source_kind, comms_room_id, escalation_card_id FROM agent_questions WHERE org_id = $1 AND id = $2",
        )
        .bind(org_id.as_str())
        .bind(question_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        let Some(meta_row) = meta_row else {
            return Ok(None);
        };
        let source_kind: String = meta_row
            .try_get("source_kind")
            .map_err(|e| map_db_err(e.into()))?;
        let comms_room_id: Option<String> = meta_row
            .try_get("comms_room_id")
            .map_err(|e| map_db_err(e.into()))?;
        let escalation_card_id: Option<String> = meta_row
            .try_get("escalation_card_id")
            .map_err(|e| map_db_err(e.into()))?;

        if source_kind == "comms" {
            let Some(ref room_id) = comms_room_id else {
                return Err(OwnerError::Conflict(COMMS_ERR_ROOM_CLOSED));
            };
            let room_row = sqlx::query(
                "SELECT status, turn_count, turn_limit, escalation_card_id FROM agent_comms_rooms WHERE org_id = $1 AND id = $2 FOR UPDATE",
            )
            .bind(org_id.as_str())
            .bind(room_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;
            let Some(room_row) = room_row else {
                return Err(OwnerError::Conflict(COMMS_ERR_ROOM_CLOSED));
            };
            let room_status: String = room_row
                .try_get("status")
                .map_err(|e| map_db_err(e.into()))?;
            if room_status == "closed" {
                return Err(OwnerError::Conflict(COMMS_ERR_ROOM_CLOSED));
            }
            let room_turn_count: i32 = room_row
                .try_get("turn_count")
                .map_err(|e| map_db_err(e.into()))?;
            let room_turn_limit: i32 = room_row
                .try_get("turn_limit")
                .map_err(|e| map_db_err(e.into()))?;
            let room_escalation_card_id: Option<String> = room_row
                .try_get("escalation_card_id")
                .map_err(|e| map_db_err(e.into()))?;

            // Skip turn-limit rejection only when synchronizing an `agent_question` after its
            // linked `DecisionCard` was already resolved via `/api/v1/inbox/{card_id}/resolve`
            // (`escalation_card_id.is_some() && linked_card.is_none()`).
            let enforce_resume_turn_limit = linked_card.is_some() || escalation_card_id.is_none();
            if enforce_resume_turn_limit {
                let will_resume = match escalation_card_id.as_deref() {
                    Some(cid) => {
                        matches!(room_status.as_str(), "needs_owner_input" | "paused")
                            && room_escalation_card_id.as_deref() == Some(cid)
                    }
                    None => room_status == "needs_owner_input" && room_escalation_card_id.is_none(),
                };
                if will_resume {
                    extend_turn_limit_if_exhausted(
                        room_turn_count,
                        room_turn_limit,
                        COMMS_ROOM_CONTINUE_TURN_INCREMENT,
                    )?;
                }
            }
        }

        let row = sqlx::query(
            r#"
            UPDATE agent_questions
            SET
                status = 'answered',
                answers_json = $3,
                answer_note = $4,
                answered_by_user_id = $5,
                answered_at = NOW(),
                updated_at = NOW()
            WHERE org_id = $1
              AND id = $2
              AND status = 'pending'
            RETURNING
                id, org_id, source_kind, chat_session_id, comms_room_id, comms_room_title,
                turn_id, escalation_card_id, asked_by_agent_id, asked_by_agent_name,
                title, context, questions_json, status, answers_json, answer_note,
                answered_at, created_at, updated_at
            "#,
        )
        .bind(org_id.as_str())
        .bind(question_id)
        .bind(answers_json)
        .bind(note.as_deref())
        .bind(answered_by_user_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        let Some(row) = row else {
            return Ok(None);
        };

        if let Some(linked) = linked_card {
            resolve_decision_card_in_tx(&mut tx, org_id, &linked.card_id, &linked.input).await?;
        }

        tx.commit()
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;
        map_agent_question_row(&row).map(Some).map_err(map_db_err)
    }

    async fn dismiss_agent_question_atomic(
        &self,
        org_id: &OrgId,
        question_id: &str,
        dismissed_by_user_id: &str,
        linked_card: Option<&LinkedEscalationCardResolution>,
    ) -> Result<Option<AgentQuestionItem>, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        let row = sqlx::query(
            r#"
            UPDATE agent_questions
            SET
                status = 'dismissed',
                answered_by_user_id = $3,
                answered_at = NOW(),
                updated_at = NOW()
            WHERE org_id = $1
              AND id = $2
              AND status = 'pending'
            RETURNING
                id, org_id, source_kind, chat_session_id, comms_room_id, comms_room_title,
                turn_id, escalation_card_id, asked_by_agent_id, asked_by_agent_name,
                title, context, questions_json, status, answers_json, answer_note,
                answered_at, created_at, updated_at
            "#,
        )
        .bind(org_id.as_str())
        .bind(question_id)
        .bind(dismissed_by_user_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;

        let Some(row) = row else {
            return Ok(None);
        };

        if let Some(linked) = linked_card {
            resolve_decision_card_in_tx(&mut tx, org_id, &linked.card_id, &linked.input).await?;
        }

        tx.commit()
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;
        map_agent_question_row(&row).map(Some).map_err(map_db_err)
    }

    async fn reopen_agent_question_after_delivery_error(
        &self,
        org_id: &OrgId,
        question_id: &str,
    ) -> Result<Option<AgentQuestionItem>, OwnerError> {
        let mut tx = self
            .repos
            .pool()
            .begin()
            .await
            .map_err(|e| map_db_err(e.into()))?;

        // Read `source_kind` + `comms_room_id` first so we can lock `agent_comms_rooms` BEFORE
        // updating `agent_questions` (matching `close_comms_room` / `create_agent_question` lock
        // order and preventing deadlocks).
        let meta_row = sqlx::query(
            "SELECT source_kind, comms_room_id, escalation_card_id FROM agent_questions WHERE org_id = $1 AND id = $2",
        )
        .bind(org_id.as_str())
        .bind(question_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|e| map_db_err(e.into()))?;
        let Some(meta_row) = meta_row else {
            return Ok(None);
        };
        let source_kind: String = meta_row
            .try_get("source_kind")
            .map_err(|e| map_db_err(e.into()))?;
        let comms_room_id: Option<String> = meta_row
            .try_get("comms_room_id")
            .map_err(|e| map_db_err(e.into()))?;
        let escalation_card_id: Option<String> = meta_row
            .try_get("escalation_card_id")
            .map_err(|e| map_db_err(e.into()))?;

        // Never mutate a card-backed question after commit so `answers_json` is never wiped while
        // the linked `DecisionCard` remains resolved.
        if escalation_card_id.is_some() {
            return Ok(None);
        }

        let room_closed_or_missing = if source_kind == "comms" {
            if let Some(ref room_id) = comms_room_id {
                let room_row = sqlx::query(
                    "SELECT status FROM agent_comms_rooms WHERE org_id = $1 AND id = $2 FOR SHARE",
                )
                .bind(org_id.as_str())
                .bind(room_id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|e| map_db_err(map_write_error(e)))?;
                match room_row {
                    Some(row) => {
                        let status: String =
                            row.try_get("status").map_err(|e| map_db_err(e.into()))?;
                        status == "closed"
                    }
                    None => true,
                }
            } else {
                true
            }
        } else {
            false
        };

        let row = if room_closed_or_missing {
            sqlx::query(
                r#"
                UPDATE agent_questions
                SET
                    status = 'dismissed',
                    answers_json = NULL,
                    answer_note = NULL,
                    answered_by_user_id = NULL,
                    answered_at = COALESCE(answered_at, NOW()),
                    updated_at = GREATEST(updated_at + interval '1 microsecond', NOW())
                WHERE org_id = $1
                  AND id = $2
                  AND status = 'answered'
                RETURNING
                    id, org_id, source_kind, chat_session_id, comms_room_id, comms_room_title,
                    turn_id, escalation_card_id, asked_by_agent_id, asked_by_agent_name,
                    title, context, questions_json, status, answers_json, answer_note,
                    answered_at, created_at, updated_at
                "#,
            )
            .bind(org_id.as_str())
            .bind(question_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?
        } else {
            sqlx::query(
                r#"
                UPDATE agent_questions
                SET
                    status = 'pending',
                    answers_json = NULL,
                    answer_note = NULL,
                    answered_by_user_id = NULL,
                    answered_at = NULL,
                    updated_at = GREATEST(updated_at + interval '1 microsecond', NOW())
                WHERE org_id = $1
                  AND id = $2
                  AND status = 'answered'
                RETURNING
                    id, org_id, source_kind, chat_session_id, comms_room_id, comms_room_title,
                    turn_id, escalation_card_id, asked_by_agent_id, asked_by_agent_name,
                    title, context, questions_json, status, answers_json, answer_note,
                    answered_at, created_at, updated_at
                "#,
            )
            .bind(org_id.as_str())
            .bind(question_id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?
        };

        tx.commit()
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;
        row.as_ref()
            .map(map_agent_question_row)
            .transpose()
            .map_err(map_db_err)
    }
}

async fn resolve_decision_card_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org_id: &OrgId,
    card_id: &DecisionCardId,
    input: &ResolveDecisionCardInput,
) -> Result<ResolveDecisionCardOutcome, OwnerError> {
    let existing_row = sqlx::query(
        r#"
        SELECT
            id, org_id, product_id, project_id, ticket_id, requested_by,
            title, payload, resolution, inbox_metadata, created_at, resolved_at
        FROM decision_cards
        WHERE org_id = $1 AND id = $2
        FOR UPDATE
        "#,
    )
    .bind(org_id.as_str())
    .bind(card_id.as_str())
    .fetch_optional(&mut **tx)
    .await
    .map_err(|e| map_db_err(map_write_error(e)))?;

    let Some(existing_row) = existing_row else {
        return Err(OwnerError::NotFound("decision card not found"));
    };
    let existing = map_decision_card_record_row(&existing_row).map_err(map_db_err)?;

    let now = Utc::now();
    let plan = resolve_locked_decision_card(&existing.card, &existing.inbox_metadata, input, now)?;

    let (updated_card, updated_meta, answer_text, should_unblock, hold_reconciliation) = match plan
    {
        DecisionCardResolutionPlan::FollowUpPending {
            card,
            inbox_metadata,
        } => {
            let update_res = sqlx::query(
                r#"
                UPDATE decision_cards
                SET
                    inbox_metadata = $3,
                    updated_at = NOW()
                WHERE org_id = $1
                  AND id = $2
                  AND resolution IS NULL
                "#,
            )
            .bind(org_id.as_str())
            .bind(card_id.as_str())
            .bind(sqlx::types::Json(&inbox_metadata))
            .execute(&mut **tx)
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;

            if update_res.rows_affected() == 0 {
                return Err(OwnerError::Conflict(DECISION_CARD_ALREADY_RESOLVED_ERR));
            }

            return Ok(ResolveDecisionCardOutcome {
                record: DecisionCardRecord {
                    card,
                    inbox_metadata,
                    created_at: existing.created_at,
                    resolved_at: None,
                },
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

    // Preserve global top-down lock order (`tickets` -> `execution_runs`) before locking or
    // updating `execution_runs` so concurrent `set_ticket_stop` transactions cannot deadlock
    // (40P01). Use `FOR NO KEY UPDATE` to allow concurrent foreign-key checks.
    let locked_ticket_row = if let Some(ticket_id) = updated_card.ticket_id() {
        sqlx::query(
            r#"
            SELECT
                id, org_id, product_id, project_id, parent_ticket_id, assigned_agent_id,
                linear_issue_id, title, description, kind, stage,
                blocker_reason, blocker_owner, blocker_next_action, blocker_prior_stage,
                decision_rejection_hold, created_at, updated_at
            FROM tickets
            WHERE org_id = $1 AND id = $2
            FOR NO KEY UPDATE
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?
    } else {
        None
    };

    // Reconcile linked unknown-outcome hold execution run atomically inside this transaction
    // so `idx_execution_runs_active_agent` and `idx_execution_runs_active_ticket` are released
    // before the card leaves the pending inbox.
    if let Some(ref target) = hold_reconciliation {
        let target_outcome_str = super::backend::terminal_outcome_str(target.terminal_outcome);
        if let Some(ref exec_id) = target.execution_id {
            let run_row = sqlx::query(
                r#"
                SELECT outcome
                FROM execution_runs
                WHERE org_id = $1 AND id = $2
                FOR UPDATE
                "#,
            )
            .bind(org_id.as_str())
            .bind(exec_id.as_str())
            .fetch_optional(&mut **tx)
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;

            let Some(run_row) = run_row else {
                return Err(OwnerError::Conflict(
                    "linked unknown-outcome hold execution not found",
                ));
            };
            let current_outcome: String = run_row
                .try_get("outcome")
                .map_err(|e| map_db_err(e.into()))?;
            if current_outcome == "unknown_hold" {
                sqlx::query(
                    r#"
                    UPDATE execution_runs
                    SET
                        outcome = $3,
                        reconciliation_note = $4,
                        finished_at = $5,
                        updated_at = $5
                    WHERE org_id = $1
                      AND id = $2
                      AND outcome = 'unknown_hold'
                    "#,
                )
                .bind(org_id.as_str())
                .bind(exec_id.as_str())
                .bind(target_outcome_str)
                .bind(&target.note)
                .bind(now)
                .execute(&mut **tx)
                .await
                .map_err(|e| map_db_err(map_write_error(e)))?;
            } else if current_outcome != target_outcome_str {
                return Err(OwnerError::Conflict(
                    "linked execution is not in unknown_hold and cannot be reconciled",
                ));
            }
        } else if let Some(ticket_id) = updated_card.ticket_id() {
            sqlx::query(
                r#"
                UPDATE execution_runs
                SET
                    outcome = $3,
                    reconciliation_note = $4,
                    finished_at = $5,
                    updated_at = $5
                WHERE org_id = $1
                  AND ticket_id = $2
                  AND outcome = 'unknown_hold'
                "#,
            )
            .bind(org_id.as_str())
            .bind(ticket_id.as_str())
            .bind(target_outcome_str)
            .bind(&target.note)
            .bind(now)
            .execute(&mut **tx)
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;
        }
    }

    let resolution_json =
        serde_json::to_value(updated_card.resolution().ok_or(OwnerError::Internal)?)
            .map_err(|_| OwnerError::Internal)?;

    let update_res = sqlx::query(
        r#"
        UPDATE decision_cards
        SET
            resolution = $3,
            resolved_at = $4,
            inbox_metadata = $5,
            updated_at = NOW()
        WHERE org_id = $1
          AND id = $2
          AND resolution IS NULL
        "#,
    )
    .bind(org_id.as_str())
    .bind(card_id.as_str())
    .bind(sqlx::types::Json(resolution_json))
    .bind(now)
    .bind(sqlx::types::Json(&updated_meta))
    .execute(&mut **tx)
    .await
    .map_err(|e| map_db_err(map_write_error(e)))?;

    if update_res.rows_affected() == 0 {
        return Err(OwnerError::Conflict(DECISION_CARD_ALREADY_RESOLVED_ERR));
    }

    // Atomically answer any linked pending clarification questions.
    let q_res = sqlx::query(
        r#"
        UPDATE pending_questions
        SET
            status = 'answered',
            answer = $3,
            answered_by = $4,
            answered_at = $5,
            updated_at = NOW()
        WHERE org_id = $1
          AND decision_card_id = $2
          AND status = 'pending'
          AND (asked_by IS NULL OR lower(asked_by) <> lower($4))
        "#,
    )
    .bind(org_id.as_str())
    .bind(card_id.as_str())
    .bind(&answer_text)
    .bind(&input.operator_id)
    .bind(now)
    .execute(&mut **tx)
    .await
    .map_err(|e| map_db_err(map_write_error(e)))?;
    let answered_questions = q_res.rows_affected();

    // Atomically unblock linked ticket if it is in `blocked` stage and owner approved /
    // selected an alternative with no remaining pending questions or unresolved decision cards.
    let mut ticket_unblocked = false;
    if let Some(ticket_id) = updated_card.ticket_id()
        && let Some(ticket_row) = locked_ticket_row
    {
        let mut ticket = map_ticket_row(&ticket_row).map_err(map_db_err)?;
        let decision_rejection_hold: bool = ticket_row
            .try_get("decision_rejection_hold")
            .map_err(|e| map_db_err(e.into()))?;
        let remaining_pending = sqlx::query(
            r#"
            SELECT 1
            FROM pending_questions
            WHERE org_id = $1 AND ticket_id = $2 AND status = 'pending'
            LIMIT 1
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| map_db_err(e.into()))?
        .is_some();

        let remaining_pending_cards = sqlx::query(
            r#"
            SELECT 1
            FROM decision_cards
            WHERE org_id = $1 AND ticket_id = $2 AND resolution IS NULL
            LIMIT 1
            "#,
        )
        .bind(org_id.as_str())
        .bind(ticket_id.as_str())
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| map_db_err(e.into()))?
        .is_some();

        if should_unblock
            && !remaining_pending
            && !remaining_pending_cards
            && !decision_rejection_hold
            && ticket.workflow.stage() == TicketStage::Blocked
            && ticket.workflow.unblock().is_ok()
        {
            let (b_reason, b_owner, b_next, b_prior) = split_blocker(ticket.workflow.blocker());
            sqlx::query(
                r#"
                UPDATE tickets
                SET
                    stage = $3,
                    blocker_reason = $4,
                    blocker_owner = $5,
                    blocker_next_action = $6,
                    blocker_prior_stage = $7,
                    decision_rejection_hold = FALSE,
                    updated_at = NOW()
                WHERE org_id = $1 AND id = $2
                "#,
            )
            .bind(org_id.as_str())
            .bind(ticket_id.as_str())
            .bind(ticket.workflow.stage().as_str())
            .bind(b_reason)
            .bind(b_owner)
            .bind(b_next)
            .bind(b_prior)
            .execute(&mut **tx)
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;
            ticket_unblocked = true;
        } else {
            let next_rejection_hold = ticket.workflow.stage() == TicketStage::Blocked
                && (decision_rejection_hold || !should_unblock);
            sqlx::query(
                r#"
                UPDATE tickets
                SET
                    decision_rejection_hold = $3,
                    updated_at = NOW()
                WHERE org_id = $1 AND id = $2
                "#,
            )
            .bind(org_id.as_str())
            .bind(ticket_id.as_str())
            .bind(next_rejection_hold)
            .execute(&mut **tx)
            .await
            .map_err(|e| map_db_err(map_write_error(e)))?;
        }
    }

    Ok(ResolveDecisionCardOutcome {
        record: DecisionCardRecord {
            card: updated_card,
            inbox_metadata: updated_meta,
            created_at: existing.created_at,
            resolved_at: Some(now),
        },
        answered_questions,
        ticket_unblocked,
    })
}

async fn load_pg_org_roster_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org_id: &OrgId,
) -> Result<OrgRoster, OwnerError> {
    let org_row = sqlx::query("SELECT id, name, slug FROM organizations WHERE id = $1")
        .bind(org_id.as_str())
        .fetch_optional(&mut **tx)
        .await
        .map_err(|e| map_db_err(e.into()))?
        .ok_or(OwnerError::NotFound("organization not found"))?;
    let org = Organization::new(
        OrgId::new(
            org_row
                .try_get::<String, _>("id")
                .map_err(|e| map_db_err(e.into()))?,
        )
        .map_err(|e| map_db_err(e.into()))?,
        org_row
            .try_get::<String, _>("name")
            .map_err(|e| map_db_err(e.into()))?,
        org_row
            .try_get::<String, _>("slug")
            .map_err(|e| map_db_err(e.into()))?,
    )
    .map_err(|_| OwnerError::Internal)?;

    let agent_rows = sqlx::query(
        r#"
        SELECT id, org_id, team_id, name, role, runtime_kind, host_id, reports_to, status, chat_autonomy_mode
        FROM agents
        WHERE org_id = $1
        ORDER BY id ASC
        FOR NO KEY UPDATE
        "#,
    )
    .bind(org_id.as_str())
    .fetch_all(&mut **tx)
    .await
    .map_err(|e| map_db_err(e.into()))?;

    let team_rows = sqlx::query(
        "SELECT id, org_id, name, team_key, lead_agent_id FROM teams WHERE org_id = $1 ORDER BY id ASC",
    )
    .bind(org_id.as_str())
    .fetch_all(&mut **tx)
    .await
    .map_err(|e| map_db_err(e.into()))?;

    let mut roster = OrgRoster::new();
    roster
        .register_organization(org)
        .map_err(|_| OwnerError::Internal)?;

    let mut pending_leads = Vec::new();
    for row in &team_rows {
        let tid = TeamId::new(
            row.try_get::<String, _>("id")
                .map_err(|e| map_db_err(e.into()))?,
        )
        .map_err(|e| map_db_err(e.into()))?;
        let name: String = row.try_get("name").map_err(|e| map_db_err(e.into()))?;
        let key: String = row.try_get("team_key").map_err(|e| map_db_err(e.into()))?;
        let lead = row
            .try_get::<Option<String>, _>("lead_agent_id")
            .map_err(|e| map_db_err(e.into()))?
            .map(AgentId::new)
            .transpose()
            .map_err(|e| map_db_err(e.into()))?;
        roster
            .register_team(
                Team::new(tid.clone(), org_id.clone(), name, key)
                    .map_err(|_| OwnerError::Internal)?,
            )
            .map_err(|_| OwnerError::Internal)?;
        if let Some(lead_id) = lead {
            pending_leads.push((tid, lead_id));
        }
    }

    let mut pending_managers = Vec::new();
    for row in &agent_rows {
        let aid = AgentId::new(
            row.try_get::<String, _>("id")
                .map_err(|e| map_db_err(e.into()))?,
        )
        .map_err(|e| map_db_err(e.into()))?;
        let tid = TeamId::new(
            row.try_get::<String, _>("team_id")
                .map_err(|e| map_db_err(e.into()))?,
        )
        .map_err(|e| map_db_err(e.into()))?;
        let name: String = row.try_get("name").map_err(|e| map_db_err(e.into()))?;
        let role: String = row.try_get("role").map_err(|e| map_db_err(e.into()))?;
        let runtime = runtime_kind_from_str(
            &row.try_get::<String, _>("runtime_kind")
                .map_err(|e| map_db_err(e.into()))?,
        )
        .map_err(map_db_err)?;
        let host = row
            .try_get::<Option<String>, _>("host_id")
            .map_err(|e| map_db_err(e.into()))?
            .map(HostId::new)
            .transpose()
            .map_err(|e| map_db_err(e.into()))?;
        let mgr = row
            .try_get::<Option<String>, _>("reports_to")
            .map_err(|e| map_db_err(e.into()))?
            .map(AgentId::new)
            .transpose()
            .map_err(|e| map_db_err(e.into()))?;
        let status = agent_status_from_str(
            &row.try_get::<String, _>("status")
                .map_err(|e| map_db_err(e.into()))?,
        )
        .map_err(map_db_err)?;
        let autonomy: ChatAutonomyMode = row
            .try_get::<String, _>("chat_autonomy_mode")
            .map_err(|e| map_db_err(e.into()))?
            .parse()
            .map_err(|_| OwnerError::Internal)?;

        let agent = match host {
            Some(h) => {
                Agent::new_with_host(aid.clone(), org_id.clone(), tid, name, role, runtime, h)
            }
            None => Agent::new(aid.clone(), org_id.clone(), tid, name, role, runtime),
        }
        .map_err(|_| OwnerError::Internal)?
        .with_status(status)
        .with_chat_autonomy_mode(autonomy);

        roster
            .register_agent(agent)
            .map_err(|_| OwnerError::Internal)?;
        if let Some(m) = mgr {
            pending_managers.push((aid, m));
        }
    }
    for (aid, m) in pending_managers {
        roster
            .set_manager(&aid, Some(m))
            .map_err(|_| OwnerError::Internal)?;
    }
    for (tid, lead) in pending_leads {
        roster
            .set_team_lead_hydrated(&tid, Some(lead))
            .map_err(|_| OwnerError::Internal)?;
    }
    Ok(roster)
}

fn map_comms_room_row(row: &sqlx::postgres::PgRow) -> Result<CommsRoomRecord, DbError> {
    let id = RoomId::new(row.try_get::<String, _>("id")?)?;
    let org_id = OrgId::new(row.try_get::<String, _>("org_id")?)?;
    let title: String = row.try_get("title")?;
    let topic: String = row.try_get("topic")?;
    let kind: CommsRoomKind = row
        .try_get::<String, _>("kind")?
        .parse()
        .map_err(|e: dispatch_core::CommsError| DbError::InvalidData(e.to_string()))?;
    let status: CommsRoomStatus = row
        .try_get::<String, _>("status")?
        .parse()
        .map_err(|e: dispatch_core::CommsError| DbError::InvalidData(e.to_string()))?;
    let pause_reason: Option<String> = row.try_get("pause_reason")?;
    let created_by_agent_id = row
        .try_get::<Option<String>, _>("created_by_agent_id")?
        .map(AgentId::new)
        .transpose()?;
    let created_by_owner: bool = row.try_get("created_by_owner")?;
    let parent_chat_session_id = row
        .try_get::<Option<String>, _>("parent_chat_session_id")?
        .map(ChatSessionId::new)
        .transpose()?;
    let product_id = row
        .try_get::<Option<String>, _>("product_id")?
        .map(ProductId::new)
        .transpose()?;
    let project_id = row
        .try_get::<Option<String>, _>("project_id")?
        .map(ProjectId::new)
        .transpose()?;
    let ticket_id = row
        .try_get::<Option<String>, _>("ticket_id")?
        .map(TicketId::new)
        .transpose()?;
    let turn_count: i32 = row.try_get("turn_count")?;
    let turn_limit: i32 = row.try_get("turn_limit")?;
    let escalation_card_id = row
        .try_get::<Option<String>, _>("escalation_card_id")?
        .map(DecisionCardId::new)
        .transpose()?;
    let created_at: DateTime<Utc> = row.try_get("created_at")?;
    let updated_at: DateTime<Utc> = row.try_get("updated_at")?;
    let closed_at: Option<DateTime<Utc>> = row.try_get("closed_at")?;
    Ok(CommsRoomRecord {
        id,
        org_id,
        title,
        topic,
        kind,
        status,
        pause_reason,
        created_by_agent_id,
        created_by_owner,
        parent_chat_session_id,
        product_id,
        project_id,
        ticket_id,
        turn_count,
        turn_limit,
        escalation_card_id,
        created_at,
        updated_at,
        closed_at,
    })
}

fn map_comms_participant_row(
    row: &sqlx::postgres::PgRow,
) -> Result<CommsParticipantRecord, DbError> {
    let room_id = RoomId::new(row.try_get::<String, _>("room_id")?)?;
    let agent_id = AgentId::new(row.try_get::<String, _>("agent_id")?)?;
    let org_id = OrgId::new(row.try_get::<String, _>("org_id")?)?;
    let invited_by_agent_id = row
        .try_get::<Option<String>, _>("invited_by_agent_id")?
        .map(AgentId::new)
        .transpose()?;
    let invited_by_owner: bool = row.try_get("invited_by_owner")?;
    let joined_at: DateTime<Utc> = row.try_get("joined_at")?;
    Ok(CommsParticipantRecord {
        room_id,
        agent_id,
        org_id,
        invited_by_agent_id,
        invited_by_owner,
        joined_at,
    })
}

fn map_comms_message_row(row: &sqlx::postgres::PgRow) -> Result<CommsMessageRecord, DbError> {
    let id = RoomMessageId::new(row.try_get::<String, _>("id")?)?;
    let org_id = OrgId::new(row.try_get::<String, _>("org_id")?)?;
    let room_id = RoomId::new(row.try_get::<String, _>("room_id")?)?;
    let seq: i64 = row.try_get("seq")?;
    let sender_kind: CommsMessageSenderKind = row
        .try_get::<String, _>("sender_kind")?
        .parse()
        .map_err(|e: dispatch_core::CommsError| DbError::InvalidData(e.to_string()))?;
    let sender_agent_id = row
        .try_get::<Option<String>, _>("sender_agent_id")?
        .map(AgentId::new)
        .transpose()?;
    let turn_id = row
        .try_get::<Option<String>, _>("turn_id")?
        .map(RoomTurnId::new)
        .transpose()?;
    let content: String = row.try_get("content")?;
    let mentions_json: sqlx::types::Json<Value> = row.try_get("mentioned_agent_ids")?;
    let mentioned_agent_ids: Vec<AgentId> = serde_json::from_value(mentions_json.0)?;
    let model: Option<String> = row.try_get("model")?;
    let tool_summary_json = row
        .try_get::<Option<sqlx::types::Json<Value>>, _>("tool_summary_json")?
        .map(|j| j.0);
    let created_at: DateTime<Utc> = row.try_get("created_at")?;
    Ok(CommsMessageRecord {
        id,
        org_id,
        room_id,
        seq,
        sender_kind,
        sender_agent_id,
        turn_id,
        content,
        mentioned_agent_ids,
        model,
        tool_summary_json,
        created_at,
    })
}

fn map_comms_turn_row(row: &sqlx::postgres::PgRow) -> Result<CommsTurnRecord, DbError> {
    let id = RoomTurnId::new(row.try_get::<String, _>("id")?)?;
    let org_id = OrgId::new(row.try_get::<String, _>("org_id")?)?;
    let room_id = RoomId::new(row.try_get::<String, _>("room_id")?)?;
    let target_agent_id = AgentId::new(row.try_get::<String, _>("target_agent_id")?)?;
    let triggered_by_message_id =
        RoomMessageId::new(row.try_get::<String, _>("triggered_by_message_id")?)?;
    let status: CommsTurnStatus = row
        .try_get::<String, _>("status")?
        .parse()
        .map_err(|e: dispatch_core::CommsError| DbError::InvalidData(e.to_string()))?;
    let error_message: Option<String> = row.try_get("error_message")?;
    let created_at: DateTime<Utc> = row.try_get("created_at")?;
    let started_at: Option<DateTime<Utc>> = row.try_get("started_at")?;
    let completed_at: Option<DateTime<Utc>> = row.try_get("completed_at")?;
    let leased_until: Option<DateTime<Utc>> = row.try_get("leased_until")?;
    Ok(CommsTurnRecord {
        id,
        org_id,
        room_id,
        target_agent_id,
        triggered_by_message_id,
        status,
        error_message,
        created_at,
        started_at,
        completed_at,
        leased_until,
    })
}

fn map_comms_event_row(row: &sqlx::postgres::PgRow) -> Result<CommsEventRecord, DbError> {
    let org_id = OrgId::new(row.try_get::<String, _>("org_id")?)?;
    let room_id = RoomId::new(row.try_get::<String, _>("room_id")?)?;
    let seq: i64 = row.try_get("seq")?;
    let turn_id = row
        .try_get::<Option<String>, _>("turn_id")?
        .map(RoomTurnId::new)
        .transpose()?;
    let event_type: String = row.try_get("event_type")?;
    let payload: sqlx::types::Json<Value> = row.try_get("payload_json")?;
    let created_at: DateTime<Utc> = row.try_get("created_at")?;
    Ok(CommsEventRecord {
        org_id,
        room_id,
        seq,
        turn_id,
        event_type,
        payload_json: payload.0,
        created_at,
    })
}

fn map_org_runtime_model_policy_row(
    row: &sqlx::postgres::PgRow,
) -> Result<OrgRuntimeModelPolicyRecord, DbError> {
    let org_id_raw: String = row.try_get("org_id")?;
    let runtime_raw: String = row.try_get("runtime_kind")?;
    Ok(OrgRuntimeModelPolicyRecord {
        org_id: OrgId::new(org_id_raw)
            .map_err(|e| DbError::InvalidData(format!("invalid org_id: {e}")))?,
        runtime_kind: runtime_kind_from_str(&runtime_raw)?,
        allowed_models: row.try_get("allowed_models")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn map_linked_host_row(row: &sqlx::postgres::PgRow) -> Result<LinkedHostRecord, DbError> {
    let id_raw: String = row.try_get("id")?;
    let org_id_raw: String = row.try_get("org_id")?;
    let installed: sqlx::types::Json<Value> = row.try_get("installed_runtimes_json")?;
    let max_concurrent_raw: Option<i32> = row.try_get("max_concurrent_runs")?;
    let max_concurrent_runs = max_concurrent_raw
        .map(|v| {
            u32::try_from(v)
                .map_err(|_| DbError::InvalidData(format!("invalid max_concurrent_runs: {v}")))
        })
        .transpose()?;
    Ok(LinkedHostRecord {
        id: HostId::new(id_raw)
            .map_err(|e| DbError::InvalidData(format!("invalid host_id: {e}")))?,
        org_id: OrgId::new(org_id_raw)
            .map_err(|e| DbError::InvalidData(format!("invalid org_id: {e}")))?,
        name: row.try_get("name")?,
        kind: row.try_get("kind")?,
        token_hash: row.try_get("token_hash")?,
        status: row.try_get("status")?,
        hostname: row.try_get("hostname")?,
        os: row.try_get("os")?,
        arch: row.try_get("arch")?,
        daemon_version: row.try_get("daemon_version")?,
        installed_runtimes_json: installed.0,
        max_concurrent_runs,
        last_seen_at: row.try_get("last_seen_at")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn map_host_pairing_token_row(
    row: &sqlx::postgres::PgRow,
) -> Result<HostPairingTokenRecord, DbError> {
    let org_id_raw: String = row.try_get("org_id")?;
    let consumed_host_raw: Option<String> = row.try_get("consumed_host_id")?;
    let consumed_host_id = consumed_host_raw
        .map(HostId::new)
        .transpose()
        .map_err(|e| DbError::InvalidData(format!("invalid consumed_host_id: {e}")))?;
    Ok(HostPairingTokenRecord {
        id: row.try_get("id")?,
        org_id: OrgId::new(org_id_raw)
            .map_err(|e| DbError::InvalidData(format!("invalid org_id: {e}")))?,
        token_hash: row.try_get("token_hash")?,
        label: row.try_get("label")?,
        expires_at: row.try_get("expires_at")?,
        consumed_at: row.try_get("consumed_at")?,
        consumed_host_id,
        created_at: row.try_get("created_at")?,
    })
}

fn map_agent_harness_auth_row(
    row: &sqlx::postgres::PgRow,
) -> Result<AgentHarnessAuthRecord, DbError> {
    let agent_id_raw: String = row.try_get("agent_id")?;
    let org_id_raw: String = row.try_get("org_id")?;
    let runtime_raw: String = row.try_get("runtime_kind")?;
    let config_json: sqlx::types::Json<Value> = row.try_get("config_json")?;
    Ok(AgentHarnessAuthRecord {
        agent_id: AgentId::new(agent_id_raw)
            .map_err(|e| DbError::InvalidData(format!("invalid agent_id: {e}")))?,
        org_id: OrgId::new(org_id_raw)
            .map_err(|e| DbError::InvalidData(format!("invalid org_id: {e}")))?,
        runtime_kind: runtime_kind_from_str(&runtime_raw)?,
        mode: row.try_get("mode")?,
        config_json: config_json.0,
        encrypted_secret_blob: row.try_get("encrypted_secret_blob")?,
        secret_nonce: row.try_get("secret_nonce")?,
        account_hint: row.try_get("account_hint")?,
        last_verified_at: row.try_get("last_verified_at")?,
        last_status: row.try_get("last_status")?,
        last_error: row.try_get("last_error")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

fn map_runtime_provider_config_row(
    row: &sqlx::postgres::PgRow,
) -> Result<RuntimeProviderConfigRecord, DbError> {
    let org_id_raw: String = row.try_get("org_id")?;
    let runtime_raw: String = row.try_get("runtime_kind")?;
    let config_json: sqlx::types::Json<Value> = row.try_get("config_json")?;
    Ok(RuntimeProviderConfigRecord {
        org_id: OrgId::new(org_id_raw)
            .map_err(|e| DbError::InvalidData(format!("invalid org_id: {e}")))?,
        runtime_kind: runtime_kind_from_str(&runtime_raw)?,
        mode: row.try_get("mode")?,
        config_json: config_json.0,
        encrypted_secret_blob: row.try_get("encrypted_secret_blob")?,
        secret_nonce: row.try_get("secret_nonce")?,
        enabled: row.try_get("enabled")?,
        last_verified_at: row.try_get("last_verified_at")?,
        last_status: row.try_get("last_status")?,
        last_error: row.try_get("last_error")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

async fn upsert_chat_runtime_handle_in_locked_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    record: &AgentChatRuntimeHandleRecord,
) -> Result<(), OwnerError> {
    sqlx::query(
        r#"
            INSERT INTO agent_chat_runtime_handles (
                org_id, session_id, runtime_kind, handle_json, updated_at
            )
            VALUES ($1, $2, $3, $4, $5)
            ON CONFLICT (session_id)
            DO UPDATE SET
                runtime_kind = EXCLUDED.runtime_kind,
                handle_json = EXCLUDED.handle_json,
                updated_at = EXCLUDED.updated_at
            "#,
    )
    .bind(record.org_id.as_str())
    .bind(record.session_id.as_str())
    .bind(runtime_kind_to_str(record.runtime_kind))
    .bind(sqlx::types::Json(&record.handle_json))
    .bind(record.updated_at)
    .execute(&mut **tx)
    .await
    .map_err(|e| map_db_err(map_write_error(e)))?;

    Ok(())
}

// The session row lock serializes sequence allocation with every other event writer.
async fn insert_chat_event_in_locked_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    input: &AppendChatEventInput,
) -> Result<AgentChatEventRecord, OwnerError> {
    let row = sqlx::query(
        "INSERT INTO agent_chat_events (
             org_id, session_id, seq, turn_id, event_type, payload_json, created_at
         )
         SELECT $1, $2, COALESCE(MAX(seq), 0) + 1, $3, $4, $5, $6
         FROM agent_chat_events WHERE org_id = $1 AND session_id = $2
         RETURNING org_id, session_id, seq, turn_id, event_type, payload_json, created_at",
    )
    .bind(input.org_id.as_str())
    .bind(input.session_id.as_str())
    .bind(input.turn_id.as_ref().map(ChatTurnId::as_str))
    .bind(input.event_type.trim())
    .bind(sqlx::types::Json(&input.payload_json))
    .bind(Utc::now())
    .fetch_one(&mut **tx)
    .await
    .map_err(|e| map_db_err(map_write_error(e)))?;
    let event = map_chat_event_row(&row).map_err(map_db_err)?;
    if input.mark_needs_attention {
        sqlx::query(
            "UPDATE agent_chat_sessions SET needs_attention = TRUE, updated_at = $3
             WHERE org_id = $1 AND id = $2",
        )
        .bind(input.org_id.as_str())
        .bind(input.session_id.as_str())
        .bind(event.created_at)
        .execute(&mut **tx)
        .await
        .map_err(|e| map_db_err(map_write_error(e)))?;
    }
    Ok(event)
}

async fn insert_chat_message_in_locked_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    input: &AppendChatMessageInput,
    validated_content: &str,
) -> Result<(AgentChatSessionRecord, AgentChatMessageRecord), OwnerError> {
    let seq_row = sqlx::query(
        r#"
        SELECT COALESCE(MAX(seq), 0) + 1 AS next_seq
        FROM agent_chat_messages
        WHERE org_id = $1 AND session_id = $2
        "#,
    )
    .bind(input.org_id.as_str())
    .bind(input.session_id.as_str())
    .fetch_one(&mut **tx)
    .await
    .map_err(|e| map_db_err(e.into()))?;
    let next_seq: i64 = seq_row
        .try_get("next_seq")
        .map_err(|e| map_db_err(e.into()))?;

    let normalized_model = input
        .model
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string);

    let now = Utc::now();
    sqlx::query(
        r#"
        INSERT INTO agent_chat_messages (
            id,
            org_id,
            session_id,
            seq,
            role,
            content,
            model,
            status,
            created_at
        )
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
        "#,
    )
    .bind(input.id.as_str())
    .bind(input.org_id.as_str())
    .bind(input.session_id.as_str())
    .bind(next_seq)
    .bind(input.role.as_str())
    .bind(validated_content)
    .bind(normalized_model.as_deref())
    .bind(input.status.as_str())
    .bind(now)
    .execute(&mut **tx)
    .await
    .map_err(|e| map_db_err(map_write_error(e)))?;

    sqlx::query(
        r#"
        UPDATE agent_chat_sessions
        SET last_message_at = GREATEST(last_message_at, $3),
            updated_at = $3
        WHERE org_id = $1 AND id = $2
        "#,
    )
    .bind(input.org_id.as_str())
    .bind(input.session_id.as_str())
    .bind(now)
    .execute(&mut **tx)
    .await
    .map_err(|e| map_db_err(map_write_error(e)))?;

    let updated_session = fetch_chat_session_in_tx(tx, &input.org_id, &input.session_id)
        .await
        .map_err(map_db_err)?
        .ok_or(OwnerError::NotFound("chat session not found"))?;

    let msg = AgentChatMessageRecord {
        id: input.id.clone(),
        org_id: input.org_id.clone(),
        session_id: input.session_id.clone(),
        seq: next_seq,
        role: input.role,
        content: validated_content.to_string(),
        model: normalized_model,
        status: input.status,
        created_at: now,
    };
    Ok((updated_session, msg))
}

async fn fetch_chat_session_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org_id: &OrgId,
    session_id: &ChatSessionId,
) -> Result<Option<AgentChatSessionRecord>, DbError> {
    let row = sqlx::query(
        r#"
        SELECT
            s.id,
            s.org_id,
            s.agent_id,
            s.scope_kind,
            s.product_id,
            s.project_id,
            s.ticket_id,
            s.title,
            s.pinned,
            s.status,
            s.snoozed_until,
            s.last_read_seq,
            s.needs_attention,
            s.repository,
            s.base_ref,
            s.worktree_path,
            s.autonomy_override,
            s.created_at,
            s.updated_at,
            s.last_message_at,
            COALESCE(stats.message_count, 0) AS message_count,
            last_msg.content AS last_message_content,
            COALESCE(ev_stats.latest_event_seq, 0) AS latest_event_seq,
            COALESCE(pending_appr.pending_approval_count, 0) AS pending_approval_count,
            COALESCE(pending_q.pending_question_count, 0) AS pending_question_count
        FROM agent_chat_sessions s
        LEFT JOIN LATERAL (
            SELECT COUNT(*)::BIGINT AS message_count
            FROM agent_chat_messages m
            WHERE m.org_id = s.org_id AND m.session_id = s.id
        ) stats ON TRUE
        LEFT JOIN LATERAL (
            SELECT m.content
            FROM agent_chat_messages m
            WHERE m.org_id = s.org_id AND m.session_id = s.id
            ORDER BY m.seq DESC
            LIMIT 1
        ) last_msg ON TRUE
        LEFT JOIN LATERAL (
            SELECT MAX(e.seq)::BIGINT AS latest_event_seq
            FROM agent_chat_events e
            WHERE e.org_id = s.org_id AND e.session_id = s.id
        ) ev_stats ON TRUE
        LEFT JOIN LATERAL (
            SELECT COUNT(*)::BIGINT AS pending_approval_count
            FROM decision_cards dc
            WHERE dc.org_id = s.org_id
              AND dc.resolution IS NULL
              AND dc.inbox_metadata -> 'chat_approval' ->> 'session_id' = s.id
        ) pending_appr ON TRUE
        LEFT JOIN LATERAL (
            SELECT COUNT(*)::BIGINT AS pending_question_count
            FROM agent_questions aq
            WHERE aq.org_id = s.org_id
              AND aq.status = 'pending'
              AND aq.chat_session_id = s.id
        ) pending_q ON TRUE
        WHERE s.org_id = $1 AND s.id = $2
        "#,
    )
    .bind(org_id.as_str())
    .bind(session_id.as_str())
    .fetch_optional(&mut **tx)
    .await?;

    row.as_ref().map(map_chat_session_row).transpose()
}

fn map_chat_session_row(row: &sqlx::postgres::PgRow) -> Result<AgentChatSessionRecord, DbError> {
    let id = ChatSessionId::new(row.try_get::<String, _>("id")?)?;
    let org_id = OrgId::new(row.try_get::<String, _>("org_id")?)?;
    let agent_id = AgentId::new(row.try_get::<String, _>("agent_id")?)?;
    let scope_kind: ChatScopeKind = row
        .try_get::<String, _>("scope_kind")?
        .parse()
        .map_err(|e: dispatch_core::ChatError| DbError::InvalidData(e.to_string()))?;
    let product_id = row
        .try_get::<Option<String>, _>("product_id")?
        .map(ProductId::new)
        .transpose()?;
    let project_id = row
        .try_get::<Option<String>, _>("project_id")?
        .map(ProjectId::new)
        .transpose()?;
    let ticket_id = row
        .try_get::<Option<String>, _>("ticket_id")?
        .map(TicketId::new)
        .transpose()?;
    let title: String = row.try_get("title")?;
    let pinned: bool = row.try_get("pinned")?;
    let status: ChatSessionStatus = row
        .try_get::<String, _>("status")?
        .parse()
        .map_err(|e: dispatch_core::ChatError| DbError::InvalidData(e.to_string()))?;
    let snoozed_until: Option<DateTime<Utc>> = row.try_get("snoozed_until")?;
    let last_read_seq: i64 = row.try_get("last_read_seq")?;
    let latest_event_seq: i64 = row.try_get("latest_event_seq")?;
    let needs_attention: bool = row.try_get("needs_attention")?;
    let pending_approval_raw: i64 = row.try_get("pending_approval_count")?;
    let pending_approval_count = u32::try_from(pending_approval_raw.max(0)).unwrap_or(u32::MAX);
    let pending_question_raw: i64 = row.try_get("pending_question_count")?;
    let pending_question_count = u32::try_from(pending_question_raw.max(0)).unwrap_or(u32::MAX);
    let repository: Option<String> = row.try_get("repository")?;
    let base_ref: Option<String> = row.try_get("base_ref")?;
    let worktree_path: Option<String> = row.try_get("worktree_path")?;
    let autonomy_override: Option<ChatAutonomyMode> = row
        .try_get::<Option<String>, _>("autonomy_override")?
        .map(|raw| {
            raw.parse()
                .map_err(|e: dispatch_core::ChatError| DbError::InvalidData(e.to_string()))
        })
        .transpose()?;
    let message_count_raw: i64 = row.try_get("message_count")?;
    let message_count = u64::try_from(message_count_raw.max(0)).unwrap_or(0);
    let last_message_content: Option<String> = row.try_get("last_message_content")?;
    let last_message_preview = last_message_content
        .as_deref()
        .and_then(format_chat_message_preview);
    let created_at: DateTime<Utc> = row.try_get("created_at")?;
    let updated_at: DateTime<Utc> = row.try_get("updated_at")?;
    let last_message_at: DateTime<Utc> = row.try_get("last_message_at")?;

    Ok(AgentChatSessionRecord {
        id,
        org_id,
        agent_id,
        scope_kind,
        product_id,
        project_id,
        ticket_id,
        title,
        pinned,
        status,
        snoozed_until,
        last_read_seq,
        latest_event_seq,
        needs_attention,
        pending_approval_count,
        pending_question_count,
        repository,
        base_ref,
        worktree_path,
        autonomy_override,
        message_count,
        last_message_preview,
        created_at,
        updated_at,
        last_message_at,
    })
}

fn map_chat_turn_row(row: &sqlx::postgres::PgRow) -> Result<AgentChatTurnRecord, DbError> {
    let id = ChatTurnId::new(row.try_get::<String, _>("id")?)?;
    let org_id = OrgId::new(row.try_get::<String, _>("org_id")?)?;
    let session_id = ChatSessionId::new(row.try_get::<String, _>("session_id")?)?;
    let turn_seq: i64 = row.try_get("turn_seq")?;
    let mode: ChatTurnMode = row
        .try_get::<String, _>("mode")?
        .parse()
        .map_err(|e: dispatch_core::ChatError| DbError::InvalidData(e.to_string()))?;
    let status: ChatTurnStatus = row
        .try_get::<String, _>("status")?
        .parse()
        .map_err(|e: dispatch_core::ChatError| DbError::InvalidData(e.to_string()))?;
    let owner_message_id = row
        .try_get::<Option<String>, _>("owner_message_id")?
        .map(ChatMessageId::new)
        .transpose()?;
    let agent_message_id = row
        .try_get::<Option<String>, _>("agent_message_id")?
        .map(ChatMessageId::new)
        .transpose()?;
    let checkpoint_ref: Option<String> = row.try_get("checkpoint_ref")?;
    let error_summary: Option<String> = row.try_get("error_summary")?;
    let created_at: DateTime<Utc> = row.try_get("created_at")?;
    let started_at: Option<DateTime<Utc>> = row.try_get("started_at")?;
    let completed_at: Option<DateTime<Utc>> = row.try_get("completed_at")?;

    Ok(AgentChatTurnRecord {
        id,
        org_id,
        session_id,
        turn_seq,
        claim_generation: row.try_get("claim_generation")?,
        interrupt_requested_at: row.try_get("interrupt_requested_at")?,
        interrupt_reason: row.try_get("interrupt_reason")?,
        mode,
        status,
        owner_message_id,
        agent_message_id,
        checkpoint_ref,
        error_summary,
        created_at,
        started_at,
        completed_at,
        leased_until: row.try_get("leased_until")?,
    })
}

fn map_chat_event_row(row: &sqlx::postgres::PgRow) -> Result<AgentChatEventRecord, DbError> {
    let org_id = OrgId::new(row.try_get::<String, _>("org_id")?)?;
    let session_id = ChatSessionId::new(row.try_get::<String, _>("session_id")?)?;
    let seq: i64 = row.try_get("seq")?;
    let turn_id = row
        .try_get::<Option<String>, _>("turn_id")?
        .map(ChatTurnId::new)
        .transpose()?;
    let event_type: String = row.try_get("event_type")?;
    let payload: sqlx::types::Json<Value> = row.try_get("payload_json")?;
    let created_at: DateTime<Utc> = row.try_get("created_at")?;
    Ok(AgentChatEventRecord {
        org_id,
        session_id,
        seq,
        turn_id,
        event_type,
        payload_json: payload.0,
        created_at,
    })
}

fn map_chat_runtime_handle_row(
    row: &sqlx::postgres::PgRow,
) -> Result<AgentChatRuntimeHandleRecord, DbError> {
    let org_id = OrgId::new(row.try_get::<String, _>("org_id")?)?;
    let session_id = ChatSessionId::new(row.try_get::<String, _>("session_id")?)?;
    let runtime_kind = runtime_kind_from_str(&row.try_get::<String, _>("runtime_kind")?)?;
    let handle: sqlx::types::Json<Value> = row.try_get("handle_json")?;
    let updated_at: DateTime<Utc> = row.try_get("updated_at")?;
    Ok(AgentChatRuntimeHandleRecord {
        org_id,
        session_id,
        runtime_kind,
        handle_json: handle.0,
        updated_at,
    })
}

fn map_chat_message_row(row: &sqlx::postgres::PgRow) -> Result<AgentChatMessageRecord, DbError> {
    let id = ChatMessageId::new(row.try_get::<String, _>("id")?)?;
    let org_id = OrgId::new(row.try_get::<String, _>("org_id")?)?;
    let session_id = ChatSessionId::new(row.try_get::<String, _>("session_id")?)?;
    let seq: i64 = row.try_get("seq")?;
    let role: ChatMessageRole = row
        .try_get::<String, _>("role")?
        .parse()
        .map_err(|e: dispatch_core::ChatError| DbError::InvalidData(e.to_string()))?;
    let content: String = row.try_get("content")?;
    let model: Option<String> = row.try_get("model")?;
    let status: ChatMessageStatus = row
        .try_get::<String, _>("status")?
        .parse()
        .map_err(|e: dispatch_core::ChatError| DbError::InvalidData(e.to_string()))?;
    let created_at: DateTime<Utc> = row.try_get("created_at")?;

    Ok(AgentChatMessageRecord {
        id,
        org_id,
        session_id,
        seq,
        role,
        content,
        model,
        status,
        created_at,
    })
}

const fn card_kind_str(kind: &DecisionCardKind) -> &'static str {
    match kind {
        DecisionCardKind::ClarificationQuestion { .. } => "clarification_question",
        DecisionCardKind::PlanActionApproval { .. } => "plan_action_approval",
        DecisionCardKind::InfraExactPlanApproval { .. } => "infra_exact_plan_approval",
        DecisionCardKind::EscalationHoldResolution { .. } => "escalation_hold_resolution",
    }
}

fn map_decision_card_record_row(
    row: &sqlx::postgres::PgRow,
) -> Result<DecisionCardRecord, DbError> {
    let id: String = row.try_get("id")?;
    let org_id: String = row.try_get("org_id")?;
    let product_id: String = row.try_get("product_id")?;
    let project_id: Option<String> = row.try_get("project_id")?;
    let ticket_id: Option<String> = row.try_get("ticket_id")?;
    let requested_by: Option<String> = row.try_get("requested_by")?;
    let title: String = row.try_get("title")?;
    let payload: sqlx::types::Json<Value> = row.try_get("payload")?;
    let resolution: Option<sqlx::types::Json<Value>> = row.try_get("resolution")?;
    let inbox_metadata: sqlx::types::Json<Value> = row.try_get("inbox_metadata")?;
    let created_at: DateTime<Utc> = row.try_get("created_at")?;
    let resolved_at: Option<DateTime<Utc>> = row.try_get("resolved_at")?;

    let value = json!({
        "id": id,
        "org_id": org_id,
        "product_id": product_id,
        "project_id": project_id,
        "ticket_id": ticket_id,
        "requested_by": requested_by,
        "title": title,
        "kind": payload.0,
        "resolution": resolution.map(|r| r.0),
    });
    let card: DecisionCard = serde_json::from_value(value)?;
    Ok(DecisionCardRecord {
        card,
        inbox_metadata: inbox_metadata.0,
        created_at,
        resolved_at,
    })
}

fn map_agent_question_row(row: &sqlx::postgres::PgRow) -> Result<AgentQuestionItem, DbError> {
    let id: String = row.try_get("id")?;
    let org_id = OrgId::new(row.try_get::<String, _>("org_id")?)?;
    let source_kind: AgentQuestionSourceKind = row
        .try_get::<String, _>("source_kind")?
        .parse()
        .map_err(DbError::InvalidData)?;
    let chat_session_id = row
        .try_get::<Option<String>, _>("chat_session_id")?
        .map(ChatSessionId::new)
        .transpose()?;
    let comms_room_id = row
        .try_get::<Option<String>, _>("comms_room_id")?
        .map(RoomId::new)
        .transpose()?;
    let comms_room_title: Option<String> = row.try_get("comms_room_title")?;
    let turn_id: Option<String> = row.try_get("turn_id")?;
    let escalation_card_id = row
        .try_get::<Option<String>, _>("escalation_card_id")?
        .map(DecisionCardId::new)
        .transpose()?;
    let asked_by_agent_id = AgentId::new(row.try_get::<String, _>("asked_by_agent_id")?)?;
    let asked_by_agent_name: String = row.try_get("asked_by_agent_name")?;
    let title: String = row.try_get("title")?;
    let context: Option<String> = row.try_get("context")?;
    let questions_val: sqlx::types::Json<Value> = row.try_get("questions_json")?;
    let questions: Vec<AgentQuestionPrompt> = serde_json::from_value(questions_val.0)?;
    let status: AgentQuestionStatus = row
        .try_get::<String, _>("status")?
        .parse()
        .map_err(DbError::InvalidData)?;
    let answers_val: Option<sqlx::types::Json<Value>> = row.try_get("answers_json")?;
    let answers = answers_val
        .map(|v| serde_json::from_value::<Vec<AgentQuestionAnswer>>(v.0))
        .transpose()?;
    let answer_note: Option<String> = row.try_get("answer_note")?;
    let answered_at: Option<DateTime<Utc>> = row.try_get("answered_at")?;
    let created_at: DateTime<Utc> = row.try_get("created_at")?;
    let updated_at: DateTime<Utc> = row.try_get("updated_at")?;

    Ok(AgentQuestionItem {
        id,
        org_id,
        source_kind,
        chat_session_id,
        comms_room_id,
        comms_room_title,
        turn_id,
        escalation_card_id,
        asked_by_agent_id,
        asked_by_agent_name,
        title,
        context,
        questions,
        status,
        answers,
        answer_note,
        answered_at,
        created_at,
        updated_at,
    })
}

#[cfg(test)]
mod tests {
    use std::borrow::Cow;

    use super::*;
    use sqlx::error::{DatabaseError, ErrorKind};

    #[derive(Debug)]
    struct SqlState(&'static str);

    impl std::fmt::Display for SqlState {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str(self.0)
        }
    }

    impl std::error::Error for SqlState {}

    impl DatabaseError for SqlState {
        fn message(&self) -> &str {
            self.0
        }

        fn code(&self) -> Option<Cow<'_, str>> {
            Some(self.0.into())
        }

        fn as_error(&self) -> &(dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn as_error_mut(&mut self) -> &mut (dyn std::error::Error + Send + Sync + 'static) {
            self
        }

        fn into_error(self: Box<Self>) -> Box<dyn std::error::Error + Send + Sync + 'static> {
            self
        }

        fn kind(&self) -> ErrorKind {
            ErrorKind::Other
        }
    }

    fn sqlstate(code: &'static str) -> sqlx::Error {
        sqlx::Error::Database(Box::new(SqlState(code)))
    }

    #[test]
    fn availability_failures_are_not_internal_errors() {
        let io = || sqlx::Error::Io(std::io::ErrorKind::ConnectionReset.into());
        let unavailable = [sqlx::Error::PoolTimedOut, sqlx::Error::PoolClosed, io()]
            .into_iter()
            .chain(["08000", "08006", "53100", "53300", "57P01", "57P03"].map(sqlstate));
        for err in unavailable {
            let label = format!("{err:?}");
            assert!(
                matches!(map_db_err(err.into()), OwnerError::ServiceUnavailable(_)),
                "{label}"
            );
        }
        // Writes take a different conversion, which must keep the same classification.
        for err in [io(), sqlstate("57P01")] {
            assert!(matches!(
                map_db_err(map_write_error(err)),
                OwnerError::ServiceUnavailable(_)
            ));
        }
        for err in [
            sqlx::Error::RowNotFound,
            sqlstate("42703"),
            sqlstate("57014"),
        ] {
            let label = format!("{err:?}");
            assert!(
                matches!(map_db_err(err.into()), OwnerError::Internal),
                "{label}"
            );
        }
        assert!(matches!(
            map_db_err(sqlstate("40001").into()),
            OwnerError::Conflict(OWNER_ERR_TRANSIENT_DB_CONFLICT)
        ));
    }

    #[tokio::test]
    async fn closed_pool_reports_service_unavailable() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://localhost/unused")
            .unwrap();
        pool.close().await;
        let backend = PostgresOwnerBackend::new(Repositories::new(pool));
        assert!(matches!(
            backend.list_organizations().await,
            Err(OwnerError::ServiceUnavailable(_))
        ));
    }
}
