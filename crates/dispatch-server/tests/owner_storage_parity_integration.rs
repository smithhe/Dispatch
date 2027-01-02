//! Core and transactional OwnerBackend contracts, each run against a fresh memory
//! store and, when TEST_DATABASE_URL is set, a migrated PostgreSQL schema.
//! CI requires the PostgreSQL runs via REQUIRE_POSTGRES_TESTS=1.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use anyhow::Result;
use chrono::{DateTime, TimeDelta, Utc};
use dispatch_core::{
    ActionType, Agent, AgentId, COMMS_ROOM_CONTINUE_TURN_INCREMENT, ChatMessageId, ChatMessageRole,
    ChatMessageStatus, ChatScopeKind, ChatSessionId, ChatSessionStatus, ChatTurnId, ChatTurnMode,
    ChatTurnStatus, CommsMessageSenderKind, CommsRoomKind, CommsRoomStatus, CommsTurnStatus,
    DecisionActor, DecisionCard, DecisionCardId, DecisionCardKind, DecisionResolution,
    EnvironmentTier, ExecutionGuardrails, ExecutionId, ExecutionOutcome, ExecutionRecord,
    GitCommitSha, HostId, MAX_COMMS_ROOM_TURN_LIMIT, OrgId, Organization, PolicyScope, Product,
    ProductId, ProductPolicy, ProductStatus, ProjectGuardrails, ProjectId, ProjectScope,
    ProjectUsage, PullRequestRef, RepoIdentifier, ReviewGate, ReviewId, ReviewPolicy, ReviewRecord,
    ReviewVerdict, RoomId, RoomMessageId, RoomTurnId, RuntimeKind, ServerConfig, StopControl,
    StopScope, TargetEnvironment, Team, TeamId, TerminalOutcome, TicketId, TicketKind, TicketStage,
    TicketWorkflow,
};
use dispatch_server::auth::AuthService;
use dispatch_server::db::{
    ExecutionRunRecord, PendingQuestionRecord, PendingQuestionStatus, ProjectRecord, ProjectStatus,
    Repositories, RoutineRecord, TicketRecord, run_migrations,
};
use dispatch_server::owner::backend::{
    AgentChatRuntimeHandleRecord, AgentConfigMutation, AgentHarnessAuthRecord,
    AppendChatEventInput, AppendChatMessageInput, AppendCommsEventInput, AppendCommsMessageInput,
    COMMS_ERR_ESCALATION_CARD_MISMATCH, COMMS_ERR_MAX_TURN_LIMIT_REACHED, COMMS_ERR_ROOM_CLOSED,
    ChatSessionMutation, ClaimNextCommsTurnResult, CommsParticipantRecord, CommsRoomEventSeed,
    CommsRoomRecord, CompleteChatTurnInput, CompleteCommsTurnInput, ConsumeHostPairingInput,
    CreateAgentQuestionRecord, EnqueueChatTurnInput, EnqueueCommsTurnInput, EscalateCommsRoomInput,
    HostPairingTokenRecord, LinkedEscalationCardResolution, NewChatSessionInput, NewCommsRoomInput,
    OrgRuntimeModelPolicyRecord, ProductMutation, ProductPolicyMutation, ResolveDecisionCardInput,
    RuntimeProviderConfigRecord, TeamMutation, TicketMutation, TicketWorkflowMutation,
    UpdateLinkedHostInput, UpdateLinkedHostPresenceInput, ValidatedBlocker,
};
use dispatch_server::owner::{
    AgentQuestionAnswer, AgentQuestionItem, AgentQuestionPrompt, AgentQuestionSourceKind,
    AgentQuestionStatus, ChatRuntimeEngine, ChatWorktreeConfig, GitChatWorktreeManager,
    InMemoryOwnerBackend, InboxResolutionAction, InterruptChatTurnRequest, OwnerBackend,
    OwnerError, OwnerService, PostgresOwnerBackend, TicketListQuery, WorkspaceAiService,
};
use dispatch_server::runtime::{
    ChatProviderError, ChatProviderTurnOutput, ChatProviderTurnRequest, ChatTurnEvent,
    HarnessCapabilities, HarnessProvider, HarnessProviderDescriptor, MockHarnessProvider,
};
use futures_util::FutureExt;
use serde_json::json;
use sqlx::postgres::PgPoolOptions;
use tokio::sync::Notify;

struct Store {
    backend: Arc<dyn OwnerBackend>,
    fixtures: Fixtures,
}

// Execution runs, ticket questions and review gates have no create operation on OwnerBackend.
enum Fixtures {
    Memory(Arc<InMemoryOwnerBackend>),
    Postgres(Repositories),
}

impl std::ops::Deref for Store {
    type Target = dyn OwnerBackend;

    fn deref(&self) -> &Self::Target {
        self.backend.as_ref()
    }
}

impl Store {
    async fn seed_execution(&self, record: ExecutionRecord) -> Result<()> {
        match &self.fixtures {
            Fixtures::Memory(memory) => {
                memory
                    .seed_execution(ExecutionRunRecord {
                        record,
                        started_at: timestamp(),
                        updated_at: timestamp(),
                        finished_at: None,
                    })
                    .await
            }
            Fixtures::Postgres(repos) => repos.work().insert_execution_run(&record).await?,
        }
        Ok(())
    }

    async fn seed_question(&self, question: PendingQuestionRecord) -> Result<()> {
        match &self.fixtures {
            Fixtures::Memory(memory) => memory.seed_pending_question(question).await,
            Fixtures::Postgres(repos) => {
                repos.decisions().create_pending_question(&question).await?
            }
        }
        Ok(())
    }

    async fn seed_review_gate(&self, ticket: &TicketRecord, number: i64) -> Result<ReviewGate> {
        let gate = ReviewGate::new(
            PullRequestRef::new(RepoIdentifier::parse("example/app")?, number)?,
            "author",
            GitCommitSha::parse("a".repeat(40))?,
            ReviewPolicy::default(),
        )?;
        match &self.fixtures {
            Fixtures::Memory(memory) => {
                memory
                    .seed_review_gate(ticket.org_id.clone(), Some(ticket.id.clone()), gate.clone())
                    .await;
            }
            Fixtures::Postgres(repos) => {
                sqlx::query(
                    "INSERT INTO review_gates
                        (repository, pr_number, org_id, ticket_id, author, head_sha, head_history)
                     VALUES ($1, $2, $3, $4, $5, $6, ARRAY[$6])",
                )
                .bind(gate.pr().repository().as_str())
                .bind(number)
                .bind(ticket.org_id.as_str())
                .bind(ticket.id.as_str())
                .bind(gate.author())
                .bind(gate.head_sha().as_str())
                .execute(repos.pool())
                .await?;
            }
        }
        Ok(gate)
    }

    async fn approve_review_gate(
        &self,
        ticket: &TicketRecord,
        gate: &mut ReviewGate,
    ) -> Result<()> {
        let review = ReviewRecord::new(
            ReviewId::new(format!("review_{}", gate.pr().number()))?,
            gate.pr().clone(),
            "reviewer",
            gate.head_sha().clone(),
            ReviewVerdict::Approve,
            1,
            "Approved",
        )?;
        gate.record_review_for_current_generation(review.clone())?;
        match &self.fixtures {
            Fixtures::Memory(memory) => {
                memory
                    .seed_review_gate(ticket.org_id.clone(), Some(ticket.id.clone()), gate.clone())
                    .await;
            }
            Fixtures::Postgres(repos) => {
                repos
                    .review_gates()
                    .record_review(&ticket.org_id, gate.pr(), review, None)
                    .await?;
            }
        }
        Ok(())
    }

    // Open both connections before the writers start. A cold second connection
    // can serialize the first race even if a transaction loses its row lock.
    async fn warm_connections(&self) -> Result<()> {
        let org = &org();
        tokio::try_join!(self.list_agents_for_org(org), self.list_agents_for_org(org))?;
        Ok(())
    }
}

const RACE_ROUNDS: usize = 12;

fn org() -> OrgId {
    OrgId::new("org_north").unwrap()
}

fn other_org() -> OrgId {
    OrgId::new("org_south").unwrap()
}

fn team() -> TeamId {
    TeamId::new("team_build").unwrap()
}

fn second_team() -> TeamId {
    TeamId::new("team_design").unwrap()
}

fn agent() -> AgentId {
    AgentId::new("agent_builder").unwrap()
}

fn lead() -> AgentId {
    AgentId::new("agent_lead").unwrap()
}

fn timestamp() -> DateTime<Utc> {
    DateTime::from_timestamp(1_700_000_000, 0).unwrap()
}

// Memory stamps these records internally and has no clock override.
async fn wait_for_next_microsecond(previous: DateTime<Utc>) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while Utc::now().timestamp_micros() <= previous.timestamp_micros() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("UTC clock did not advance past the previous record");
}

// Assign times from oldest to newest and return them for full-record assertions.
async fn set_postgres_order<const N: usize>(
    repos: &Repositories,
    update: &str,
    ids: [&str; N],
) -> Result<[DateTime<Utc>; N]> {
    let times = std::array::from_fn(|i| timestamp() + TimeDelta::seconds(i as i64));
    for (id, at) in ids.into_iter().zip(times) {
        let result = sqlx::query(update)
            .bind(at)
            .bind(org().as_str())
            .bind(id)
            .execute(repos.pool())
            .await?;
        assert_eq!(result.rows_affected(), 1, "expected one row for {id}");
    }
    Ok(times)
}

// Organizations and teams have no create operation on OwnerBackend.
fn organizations() -> [Organization; 2] {
    [
        Organization::new(org(), "North", "north").unwrap(),
        Organization::new(other_org(), "South", "south").unwrap(),
    ]
}

fn teams() -> [Team; 2] {
    [
        Team::new(team(), org(), "Build", "BLD").unwrap(),
        Team::new(second_team(), org(), "Design", "DSN").unwrap(),
    ]
}

async fn seed_agents(db: &Store) -> Result<()> {
    for (id, name) in [(lead(), "Lead"), (agent(), "Builder")] {
        let member = Agent::new(id, org(), team(), name, "Engineer", RuntimeKind::Codex)?;
        db.create_agent(&member, Some("model-a"), None).await?;
    }
    Ok(())
}

async fn run_memory(contract: impl AsyncFnOnce(Store) -> Result<()>) -> Result<()> {
    let memory = Arc::new(InMemoryOwnerBackend::new());
    for organization in organizations() {
        memory.seed_organization(organization).await?;
    }
    for team in teams() {
        memory.seed_team(team).await?;
    }
    let db = Store {
        backend: memory.clone(),
        fixtures: Fixtures::Memory(memory),
    };
    seed_agents(&db).await?;
    contract(db).await
}

fn test_database_url() -> Option<String> {
    let url = std::env::var("TEST_DATABASE_URL")
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());
    assert!(
        url.is_some() || std::env::var("REQUIRE_POSTGRES_TESTS").as_deref() != Ok("1"),
        "REQUIRE_POSTGRES_TESTS=1 is set, but TEST_DATABASE_URL is missing or empty"
    );
    url
}

async fn run_postgres(contract: impl AsyncFnOnce(Store) -> Result<()>) -> Result<()> {
    let Some(url) = test_database_url() else {
        eprintln!("Skipping PostgreSQL contract without TEST_DATABASE_URL");
        return Ok(());
    };
    let schema = format!("dispatch_parity_{:016x}", rand::random::<u64>());
    let search_path = format!(r#"SET search_path TO "{schema}""#);
    let pool = PgPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(10))
        .after_connect(move |conn, _| {
            let stmt = search_path.clone();
            Box::pin(async move {
                sqlx::query(&stmt).execute(conn).await?;
                Ok(())
            })
        })
        .connect_lazy(&url)?;
    let admin = PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(10))
        .connect(&url)
        .await?;
    if let Err(error) = sqlx::query(&format!(r#"CREATE SCHEMA "{schema}""#))
        .execute(&admin)
        .await
    {
        admin.close().await;
        return Err(error.into());
    }

    // Drop the schema even when an assertion panics or a migration fails.
    let outcome = AssertUnwindSafe(async {
        run_migrations(&pool).await?;
        let repos = Repositories::new(pool.clone());
        for organization in organizations() {
            repos.roster().create_organization(&organization).await?;
        }
        for team in teams() {
            repos.roster().create_team(&team).await?;
        }
        let db = Store {
            backend: Arc::new(PostgresOwnerBackend::new(repos.clone())),
            fixtures: Fixtures::Postgres(repos),
        };
        seed_agents(&db).await?;
        contract(db).await
    })
    .catch_unwind()
    .await;
    // Let SQLx start flushing rollbacks from dropped transactions before
    // closing the pool, including when the final assertion expects an error.
    tokio::task::yield_now().await;
    pool.close().await;
    let cleanup = sqlx::query(&format!(r#"DROP SCHEMA IF EXISTS "{schema}" CASCADE"#))
        .execute(&admin)
        .await;
    admin.close().await;
    if let Err(error) = &cleanup {
        eprintln!("Failed to drop schema {schema}: {error}");
    }
    outcome.unwrap_or_else(|panic| std::panic::resume_unwind(panic))?;
    cleanup?;
    Ok(())
}

macro_rules! contracts {
    ($($name:ident),+ $(,)?) => {
        mod memory {
            $(
                #[tokio::test]
                async fn $name() -> anyhow::Result<()> {
                    super::run_memory(super::$name).await
                }
            )+
        }
        mod postgres {
            $(
                #[tokio::test]
                async fn $name() -> anyhow::Result<()> {
                    super::run_postgres(super::$name).await
                }
            )+
        }
    };
}

contracts!(
    roster_and_reporting,
    product_project_and_ticket_scopes,
    ticket_updates_are_atomic,
    ticket_patch_and_done_immutability,
    code_ticket_requires_all_review_gates,
    stop_controls_and_execution_cancellation,
    routines_and_product_policy_narrowing,
    runtime_configuration_and_harness_auth,
    chat_workspace_and_session_lifecycle,
    chat_turn_claims_and_interruptions,
    peer_stop_waits_for_provider_exit,
    stale_provider_cannot_mutate_session,
    stopped_provider_keeps_partial_checkpoint,
    same_replica_stop_discards_finished_result,
    peer_stop_discards_finished_result,
    chat_turn_claims_have_one_winner,
    chat_replay_and_read_watermarks,
    chat_pagination_and_runtime_handles,
    chat_attention_after_approval_and_question,
    comms_membership_and_room_lifecycle,
    comms_turn_claims_have_one_winner,
    comms_mentions_and_turn_budget,
    comms_leases_and_event_replay,
    comms_room_order_and_cross_team_upgrade,
    comms_claims_oldest_mention_and_queues_follow_up,
    comms_escalation_and_owner_resume,
    closing_room_supersedes_escalations_except_unknown_holds,
    approval_resolution_has_one_winner,
    pending_card_order_and_rejection_holds,
    linked_questions_and_ticket_unblocking,
    unknown_hold_reconciliation,
    questions_preserve_the_first_answer,
    question_compensation_and_dismissal,
    linked_question_resolution_and_room_guards,
    host_pairing_has_one_winner,
    host_pairing_and_agent_binding,
);

async fn roster_and_reporting(db: Store) -> Result<()> {
    let org = &org();
    assert_eq!(db.list_organizations().await?.len(), 2);
    assert_eq!(
        db.get_organization(org).await?,
        Some(organizations()[0].clone())
    );
    assert!(db.list_agents_for_org(&other_org()).await?.is_empty());
    assert!(db.get_agent(&other_org(), &agent()).await?.is_none());

    let member = db.get_agent(org, &agent()).await?.unwrap();
    assert!(matches!(
        db.create_agent(&member, None, None).await,
        Err(OwnerError::Conflict(_))
    ));
    let change = AgentConfigMutation {
        reports_to: Some(Some(lead())),
        profile: Some(Some("Build profile".into())),
        ..Default::default()
    };
    assert!(db.mutate_agent_config(org, &agent(), &change).await?);
    let roster = db.list_agents_for_org(org).await?;
    assert_eq!(
        roster.iter().map(Agent::id).collect::<Vec<_>>(),
        [&agent(), &lead()]
    );
    assert_eq!(roster[0].reports_to(), Some(&lead()));
    let metadata = db.list_agent_metadata_for_org(org).await?;
    assert_eq!(metadata[&agent()].profile.as_deref(), Some("Build profile"));
    assert_eq!(metadata[&agent()].model.as_deref(), Some("model-a"));

    let cycle = AgentConfigMutation {
        reports_to: Some(Some(agent())),
        ..Default::default()
    };
    assert!(matches!(
        db.mutate_agent_config(org, &lead(), &cycle).await,
        Err(OwnerError::BadRequest(_))
    ));
    assert!(
        db.get_agent(org, &lead())
            .await?
            .unwrap()
            .reports_to()
            .is_none()
    );
    let promote = TeamMutation {
        lead_agent_id: Some(Some(lead())),
        ..Default::default()
    };
    db.mutate_team(org, &team(), &promote).await?.unwrap();
    let teams = db.list_teams_for_org(org).await?;
    assert_eq!(
        teams
            .iter()
            .find(|t| t.id() == &team())
            .unwrap()
            .lead_agent_id(),
        Some(&lead())
    );

    let clear = AgentConfigMutation {
        reports_to: Some(None),
        ..Default::default()
    };
    assert!(db.mutate_agent_config(org, &agent(), &clear).await?);
    assert!(
        db.get_agent(org, &agent())
            .await?
            .unwrap()
            .reports_to()
            .is_none()
    );
    Ok(())
}

fn scope(repos: &[&str]) -> PolicyScope {
    PolicyScope::new(
        repos
            .iter()
            .map(|name| RepoIdentifier::parse(*name).unwrap()),
        [TargetEnvironment::new("sandbox", EnvironmentTier::Development).unwrap()],
        [ActionType::ReadRepo, ActionType::OpenPullRequest],
    )
    .unwrap()
}

async fn create_product(db: &Store, name: &str) -> Result<ProductPolicy> {
    let id = ProductId::new(format!("prod_{name}"))?;
    let product = Product::new(id.clone(), org(), name, name, "", ProductStatus::Active)?;
    let policy = ProductPolicy {
        org_id: org(),
        product_id: id,
        scope: scope(&["example/app", "example/docs"]),
        execution_guardrails: ExecutionGuardrails::new(300, 1_800, 3_600)?,
        project_guardrails: ProjectGuardrails::new(7_200, 10, 4)?,
    };
    db.create_product_with_policy(&product, &policy, &[])
        .await?;
    Ok(policy)
}

async fn create_project(db: &Store, policy: &ProductPolicy, name: &str) -> Result<ProjectRecord> {
    let project = ProjectRecord {
        id: ProjectId::new(format!("project_{name}"))?,
        org_id: org(),
        product_id: policy.product_id.clone(),
        title: name.into(),
        description: "Project scope".into(),
        status: ProjectStatus::Active,
        usage: ProjectUsage::default(),
        created_at: timestamp(),
        updated_at: timestamp(),
    };
    let narrowed = ProjectScope::derive(project.id.clone(), policy, scope(&["example/app"]))?;
    db.create_project_with_scope(&project, Some(&narrowed), None)
        .await?;
    assert_eq!(
        db.list_project_scopes_for_org(&org())
            .await?
            .get(&project.id),
        Some(&narrowed)
    );
    Ok(project)
}

fn ticket(project: &ProjectRecord, name: &str) -> TicketRecord {
    TicketRecord {
        id: TicketId::new(format!("ticket_{name}")).unwrap(),
        org_id: org(),
        product_id: project.product_id.clone(),
        project_id: project.id.clone(),
        parent_ticket_id: None,
        assigned_agent_id: None,
        linear_issue_id: None,
        title: name.into(),
        description: "Check the release".into(),
        workflow: TicketWorkflow::new(TicketStage::Ready).unwrap(),
        created_at: timestamp(),
        updated_at: timestamp(),
    }
}

async fn product_project_and_ticket_scopes(db: Store) -> Result<()> {
    let org = &org();
    let app = create_product(&db, "app").await?;
    let tools = create_product(&db, "tools").await?;
    let main = create_project(&db, &app, "main").await?;
    let mobile = create_project(&db, &app, "mobile").await?;
    let cli = create_project(&db, &tools, "cli").await?;
    assert_eq!(db.list_products_for_org(org).await?.len(), 2);
    assert_eq!(db.list_projects_for_org(org).await?.len(), 3);
    assert_eq!(
        db.get_product_policy(org, &app.product_id).await?,
        Some(app.clone())
    );
    assert_eq!(db.get_project(org, &main.id).await?.as_ref(), Some(&main));
    assert!(
        db.get_product(&other_org(), &app.product_id)
            .await?
            .is_none()
    );
    assert!(db.get_project(&other_org(), &main.id).await?.is_none());
    assert!(
        db.list_project_scopes_for_org(&other_org())
            .await?
            .is_empty()
    );

    let product = db.get_product(org, &app.product_id).await?.unwrap().product;
    assert!(matches!(
        db.create_product_with_policy(&product, &app, &[]).await,
        Err(OwnerError::Conflict(_))
    ));
    assert!(matches!(
        db.create_project_with_scope(&main, None, None).await,
        Err(OwnerError::Conflict(_))
    ));
    let mut invalid = ticket(&main, "invalid");
    invalid.product_id = tools.product_id.clone();
    assert!(matches!(
        db.create_ticket(&invalid).await,
        Err(OwnerError::BadRequest(_))
    ));
    invalid.project_id = ProjectId::new("project_missing")?;
    assert!(matches!(
        db.create_ticket(&invalid).await,
        Err(OwnerError::NotFound(_))
    ));

    let first = ticket(&main, "first");
    let second = ticket(&mobile, "second");
    let mut earlier = ticket(&cli, "zulu");
    earlier.created_at -= TimeDelta::seconds(1);
    let mut third = ticket(&cli, "third");
    third.updated_at += TimeDelta::seconds(1);
    for item in [&second, &first, &earlier, &third] {
        db.create_ticket(item).await?;
    }
    assert!(matches!(
        db.create_ticket(&first).await,
        Err(OwnerError::Conflict(_))
    ));
    assert_eq!(
        db.list_tickets_for_org(org).await?,
        [third.clone(), earlier, first.clone(), second.clone()]
    );
    assert!(db.list_tickets_for_org(&other_org()).await?.is_empty());
    assert!(db.get_ticket(&other_org(), &first.id).await?.is_none());

    // The backend lists by organization. The owner service applies the two finer filters.
    let service = OwnerService::new(
        db.backend.clone(),
        Arc::new(ServerConfig::from_map(&Default::default())?),
    );
    for (product_id, project_id, expected) in [
        (
            Some(&app.product_id),
            None,
            vec![first.id.clone(), second.id.clone()],
        ),
        (None, Some(&mobile.id), vec![second.id.clone()]),
        (Some(&app.product_id), Some(&cli.id), vec![]),
    ] {
        let result = service
            .list_tickets(TicketListQuery {
                org_id: Some(org.to_string()),
                product_id: product_id.map(ToString::to_string),
                project_id: project_id.map(ToString::to_string),
                ..Default::default()
            })
            .await?;
        let ids: Vec<_> = result.tickets.into_iter().map(|t| t.id).collect();
        assert_eq!(ids, expected);
    }

    let archive = ProductMutation {
        name: Some("Retired tools".into()),
        status: Some(ProductStatus::Archived),
        ..Default::default()
    };
    db.mutate_product(org, &tools.product_id, &archive)
        .await?
        .unwrap();
    let updated = db
        .get_product(org, &tools.product_id)
        .await?
        .unwrap()
        .product;
    assert_eq!(updated.name(), "Retired tools");
    assert_eq!(updated.status(), ProductStatus::Archived);
    assert!(matches!(
        db.create_ticket(&ticket(&cli, "late")).await,
        Err(OwnerError::Conflict(_))
    ));
    Ok(())
}

fn transition(target_stage: Option<TicketStage>) -> TicketMutation {
    TicketMutation {
        title: None,
        description: None,
        assign_agent: None,
        workflow: TicketWorkflowMutation::TransitionStage {
            target_stage,
            blocker: None,
            verified: false,
            pr_merged: false,
        },
    }
}

async fn ticket_updates_are_atomic(db: Store) -> Result<()> {
    let policy = create_product(&db, "app").await?;
    let project = create_project(&db, &policy, "main").await?;
    db.warm_connections().await?;
    for round in 0..RACE_ROUNDS {
        let item = ticket(&project, &format!("release_{round}"));
        db.create_ticket(&item).await?;
        race_ticket_updates(&db, &item.id).await?;
    }
    Ok(())
}

async fn race_ticket_updates(db: &Store, id: &TicketId) -> Result<()> {
    let org = &org();
    let advance = transition(Some(TicketStage::InProgress));
    let edit = TicketMutation {
        title: Some("Prepare build".into()),
        description: None,
        assign_agent: Some(Some(agent())),
        workflow: TicketWorkflowMutation::None,
    };
    assert!(!db.mutate_ticket(&other_org(), id, &edit).await?);
    let (moved, edited) = tokio::join!(
        db.mutate_ticket(org, id, &advance),
        db.mutate_ticket(org, id, &edit)
    );
    assert!(moved? && edited?);
    let current = db.get_ticket(org, id).await?.unwrap();
    assert_eq!(current.title, "Prepare build");
    assert_eq!(current.assigned_agent_id, Some(agent()));
    assert_eq!(current.workflow.stage(), TicketStage::InProgress);

    let invalid = TicketMutation {
        title: Some("Do not commit".into()),
        assign_agent: Some(None),
        ..transition(Some(TicketStage::Done))
    };
    assert!(matches!(
        db.mutate_ticket(org, id, &invalid).await,
        Err(OwnerError::Conflict(_))
    ));
    assert_eq!(db.get_ticket(org, id).await?, Some(current));

    let block = TicketMutation {
        workflow: TicketWorkflowMutation::TransitionStage {
            target_stage: Some(TicketStage::Blocked),
            blocker: Some(ValidatedBlocker {
                reason: "Awaiting review".into(),
                owner: "Lead".into(),
                next_action: "Review build".into(),
            }),
            verified: false,
            pr_merged: false,
        },
        ..edit
    };
    assert!(db.mutate_ticket(org, id, &block).await?);
    let blocked = db.get_ticket(org, id).await?.unwrap();
    assert_eq!(blocked.workflow.stage(), TicketStage::Blocked);
    assert_eq!(
        blocked.workflow.blocker().unwrap().prior_stage,
        TicketStage::InProgress
    );
    assert!(matches!(
        db.mutate_ticket(org, id, &block).await,
        Err(OwnerError::Conflict(_))
    ));
    assert!(db.mutate_ticket(org, id, &transition(None)).await?);
    let restored = db.get_ticket(org, id).await?.unwrap();
    assert_eq!(restored.workflow.stage(), TicketStage::InProgress);
    assert!(restored.workflow.blocker().is_none());
    Ok(())
}

async fn ticket_patch_and_done_immutability(db: Store) -> Result<()> {
    let org = &org();
    let policy = create_product(&db, "app").await?;
    let project = create_project(&db, &policy, "main").await?;
    let mut item = ticket(&project, "notes");
    item.workflow = TicketWorkflow::new_with_kind(TicketStage::InProgress, TicketKind::NonCode)?;
    db.create_ticket(&item).await?;
    let id = &item.id;
    let patch = |stage, reason: Option<&str>, verified| TicketMutation {
        workflow: TicketWorkflowMutation::Patch {
            stage,
            blocker: reason.map(|reason| ValidatedBlocker {
                reason: reason.into(),
                owner: "Lead".into(),
                next_action: "Review notes".into(),
            }),
            verified,
            pr_merged: false,
        },
        ..transition(None)
    };
    assert!(matches!(
        db.mutate_ticket(org, id, &patch(None, Some("Review"), false))
            .await,
        Err(OwnerError::BadRequest(_))
    ));
    for (stage, reason) in [
        (Some(TicketStage::Blocked), "Review"),
        (None, "Revised"),
        (Some(TicketStage::Blocked), "Final"),
    ] {
        assert!(
            db.mutate_ticket(org, id, &patch(stage, Some(reason), false))
                .await?
        );
        let stored = db.get_ticket(org, id).await?.unwrap();
        let blocker = stored.workflow.blocker().unwrap();
        assert_eq!(blocker.prior_stage, TicketStage::InProgress);
        assert_eq!(blocker.reason, reason);
    }
    assert!(
        db.mutate_ticket(org, id, &patch(Some(TicketStage::Done), None, true))
            .await?
    );
    let done = db.get_ticket(org, id).await?.unwrap();
    assert_eq!(done.workflow.stage(), TicketStage::Done);
    assert!(done.workflow.blocker().is_none());
    let reopen = TicketMutation {
        title: Some("Do not persist".into()),
        ..patch(Some(TicketStage::Ready), None, false)
    };
    assert!(matches!(
        db.mutate_ticket(org, id, &reopen).await,
        Err(OwnerError::Conflict(_))
    ));
    assert_eq!(db.get_ticket(org, id).await?, Some(done));
    Ok(())
}

async fn code_ticket_requires_all_review_gates(db: Store) -> Result<()> {
    let org = &org();
    let policy = create_product(&db, "app").await?;
    let project = create_project(&db, &policy, "main").await?;
    let mut item = ticket(&project, "build");
    item.workflow = TicketWorkflow::new_with_kind(TicketStage::InReview, TicketKind::Code)?;
    db.create_ticket(&item).await?;
    let id = &item.id;
    let finish = TicketMutation {
        title: Some("Shipped".into()),
        workflow: TicketWorkflowMutation::TransitionStage {
            target_stage: Some(TicketStage::Done),
            blocker: None,
            verified: true,
            pr_merged: true,
        },
        ..transition(None)
    };

    // Seed in reverse order. The first approval cannot bypass a pending sibling.
    let mut second = db.seed_review_gate(&item, 22).await?;
    let mut first = db.seed_review_gate(&item, 11).await?;
    db.approve_review_gate(&item, &mut first).await?;
    assert_eq!(
        db.list_review_gates_for_ticket(org, id).await?,
        [first.clone(), second.clone()]
    );
    assert!(
        db.list_review_gates_for_ticket(&other_org(), id)
            .await?
            .is_empty()
    );
    assert!(matches!(
        db.mutate_ticket(org, id, &finish).await,
        Err(OwnerError::Conflict(_))
    ));
    assert_eq!(db.get_ticket(org, id).await?.as_ref(), Some(&item));

    db.approve_review_gate(&item, &mut second).await?;
    assert_eq!(
        db.list_review_gates_for_ticket(org, id).await?,
        [first, second]
    );
    assert!(db.mutate_ticket(org, id, &finish).await?);
    let done = db.get_ticket(org, id).await?.unwrap();
    assert_eq!(done.workflow.stage(), TicketStage::Done);
    assert_eq!(done.title, "Shipped");
    Ok(())
}

fn execution(item: &TicketRecord, outcome: ExecutionOutcome) -> Result<ExecutionRecord> {
    Ok(ExecutionRecord::from_persisted(
        ExecutionId::new("exec_build")?,
        org(),
        item.project_id.clone(),
        item.id.clone(),
        item.parent_ticket_id.iter().cloned().collect(),
        agent(),
        None,
        outcome,
        None,
        (outcome == ExecutionOutcome::UnknownHold).then(|| "Lost heartbeat".into()),
        None,
    )?)
}

async fn stop_controls_and_execution_cancellation(db: Store) -> Result<()> {
    let org = &org();
    let policy = create_product(&db, "app").await?;
    let project = create_project(&db, &policy, "main").await?;
    let parent = ticket(&project, "release");
    let mut child = ticket(&project, "build");
    child.parent_ticket_id = Some(parent.id.clone());
    db.create_ticket(&parent).await?;
    db.create_ticket(&child).await?;
    db.seed_execution(execution(&child, ExecutionOutcome::Running)?)
        .await?;

    let ticket_stop = StopControl::new(StopScope::Ticket, "Pause release")?;
    let project_stop = StopControl::new(StopScope::Project, "Pause project")?;
    assert_eq!(db.set_ticket_stop(org, &parent.id, &ticket_stop).await?, 1);
    let runs = db.list_execution_runs_for_ticket(org, &child.id).await?;
    assert_eq!(runs.len(), 1);
    assert_eq!(runs[0].record.outcome(), ExecutionOutcome::Cancelling);
    assert_eq!(runs[0].record.stop_requested(), Some(StopScope::Ticket));

    assert_eq!(
        db.set_project_stop(org, &project.id, &project_stop).await?,
        1
    );
    let runs = db.list_active_execution_runs_for_org(org).await?;
    assert_eq!(runs[0].record.stop_requested(), Some(StopScope::Project));
    let controls = db.list_stop_controls(org).await?;
    assert_eq!(controls.tickets, [(parent.id.clone(), ticket_stop)]);
    assert_eq!(controls.projects, [(project.id.clone(), project_stop)]);
    assert_eq!(
        db.list_stop_controls(&other_org()).await?,
        Default::default()
    );
    assert!(db.clear_ticket_stop(org, &parent.id).await?);
    assert!(!db.clear_ticket_stop(org, &parent.id).await?);
    assert_eq!(
        db.list_stop_controls(org).await?.projects,
        controls.projects
    );
    assert!(db.clear_project_stop(org, &project.id).await?);
    assert!(!db.clear_project_stop(org, &project.id).await?);
    assert_eq!(db.list_stop_controls(org).await?, Default::default());
    Ok(())
}

async fn routines_and_product_policy_narrowing(db: Store) -> Result<()> {
    let org = &org();
    let mut policy = create_product(&db, "app").await?;
    let project = create_project(&db, &policy, "main").await?;
    let id = &policy.product_id;
    let routine = RoutineRecord {
        id: "routine_daily".into(),
        org_id: org.clone(),
        product_id: id.clone(),
        project_id: Some(project.id),
        assigned_agent_id: Some(agent()),
        name: "Daily review".into(),
        schedule_cron: "0 9 * * *".into(),
        prompt_template: "Review changes".into(),
        enabled: true,
        last_run_at: None,
        next_run_at: Some(timestamp() + TimeDelta::days(1)),
        created_at: timestamp(),
        updated_at: timestamp(),
    };
    let mismatch = RoutineRecord {
        product_id: create_product(&db, "other").await?.product_id,
        ..routine.clone()
    };
    assert!(matches!(
        db.create_routine(&mismatch).await,
        Err(OwnerError::BadRequest(_))
    ));
    db.create_routine(&routine).await?;
    assert!(matches!(
        db.create_routine(&routine).await,
        Err(OwnerError::Conflict(_))
    ));
    assert_eq!(
        db.get_routine(org, &routine.id).await?.as_ref(),
        Some(&routine)
    );
    assert_eq!(db.list_routines_for_org(org).await?, [routine]);
    assert!(db.list_routines_for_org(&other_org()).await?.is_empty());

    let enable = ProductPolicyMutation {
        auto_merge_repositories: Some(vec!["example/docs".into(), "example/app".into()]),
        ..Default::default()
    };
    let (_, repos) = db.mutate_product_policy(org, id, &enable).await?.unwrap();
    assert_eq!(repos, ["example/app", "example/docs"]);
    let narrow = |repo| ProductPolicyMutation {
        allowed_repositories: Some(scope(&[repo]).repositories().clone()),
        ..Default::default()
    };
    // Removing the child project's repository must roll back both policy and auto-merge changes.
    assert!(matches!(
        db.mutate_product_policy(org, id, &narrow("example/docs"))
            .await,
        Err(OwnerError::Conflict(_))
    ));
    assert_eq!(
        db.get_product_policy(org, id).await?.as_ref(),
        Some(&policy)
    );
    assert_eq!(db.list_product_auto_merge_repos(org).await?[id], repos);

    let (updated, repos) = db
        .mutate_product_policy(org, id, &narrow("example/app"))
        .await?
        .unwrap();
    policy.scope = scope(&["example/app"]);
    assert_eq!(updated, policy);
    assert_eq!(repos, ["example/app"]);
    assert_eq!(db.get_product_policy(org, id).await?, Some(updated));
    assert_eq!(db.list_product_auto_merge_repos(org).await?[id], repos);
    Ok(())
}

async fn runtime_configuration_and_harness_auth(db: Store) -> Result<()> {
    let org = &org();
    let runtime = RuntimeKind::Codex;
    let mut provider = RuntimeProviderConfigRecord {
        org_id: org.clone(),
        runtime_kind: runtime,
        mode: "local".into(),
        config_json: json!({"model": "model-a"}),
        encrypted_secret_blob: None,
        secret_nonce: None,
        enabled: true,
        last_verified_at: None,
        last_status: None,
        last_error: None,
        created_at: timestamp(),
        updated_at: timestamp(),
    };
    let mut auth = AgentHarnessAuthRecord {
        org_id: org.clone(),
        agent_id: agent(),
        runtime_kind: runtime,
        mode: "local".into(),
        config_json: json!({}),
        encrypted_secret_blob: None,
        secret_nonce: None,
        account_hint: None,
        last_verified_at: None,
        last_status: None,
        last_error: None,
        created_at: timestamp(),
        updated_at: timestamp(),
    };
    let mut policy = OrgRuntimeModelPolicyRecord {
        org_id: org.clone(),
        runtime_kind: runtime,
        allowed_models: vec![],
        updated_at: timestamp(),
    };
    assert_eq!(
        db.upsert_runtime_provider_config(&provider).await?,
        provider
    );
    assert_eq!(db.upsert_agent_harness_auth(&auth).await?, auth);
    assert_eq!(db.upsert_org_runtime_model_policy(&policy).await?, policy);
    let later = timestamp() + TimeDelta::minutes(1);
    provider.config_json = json!({"model": "model-b"});
    provider.enabled = false;
    provider.updated_at = later;
    auth.account_hint = Some("builder".into());
    auth.last_status = Some("connected".into());
    auth.updated_at = later;
    policy.allowed_models = vec!["model-b".into()];
    policy.updated_at = later;
    assert_eq!(
        db.upsert_runtime_provider_config(&provider).await?,
        provider
    );
    assert_eq!(db.upsert_agent_harness_auth(&auth).await?, auth);
    assert_eq!(db.upsert_org_runtime_model_policy(&policy).await?, policy);

    let invalid = AgentHarnessAuthRecord {
        secret_nonce: Some(vec![0; 12]),
        ..auth.clone()
    };
    assert!(matches!(
        db.upsert_agent_harness_auth(&invalid).await,
        Err(OwnerError::BadRequest(_))
    ));
    assert_eq!(
        db.get_runtime_provider_config(org, runtime).await?.as_ref(),
        Some(&provider)
    );
    assert_eq!(
        db.get_agent_harness_auth(org, &agent()).await?.as_ref(),
        Some(&auth)
    );
    assert_eq!(
        db.get_org_runtime_model_policy(org, runtime)
            .await?
            .as_ref(),
        Some(&policy)
    );
    assert_eq!(db.list_runtime_provider_configs(org).await?, [provider]);
    assert_eq!(db.list_agent_harness_auth_for_org(org).await?, [auth]);
    assert_eq!(db.list_org_runtime_model_policies(org).await?, [policy]);
    assert!(
        db.list_runtime_provider_configs(&other_org())
            .await?
            .is_empty()
    );
    assert!(
        db.list_agent_harness_auth_for_org(&other_org())
            .await?
            .is_empty()
    );
    assert!(
        db.list_org_runtime_model_policies(&other_org())
            .await?
            .is_empty()
    );
    assert!(db.delete_agent_harness_auth(org, &agent()).await?);
    assert!(db.get_agent_harness_auth(org, &agent()).await?.is_none());
    Ok(())
}

fn chat(id: &str) -> NewChatSessionInput {
    NewChatSessionInput {
        id: ChatSessionId::new(id).unwrap(),
        org_id: org(),
        agent_id: agent(),
        scope_kind: ChatScopeKind::Workspace,
        product_id: None,
        project_id: None,
        ticket_id: None,
        title: "Release notes".into(),
        pinned: false,
        repository: None,
        base_ref: None,
        autonomy_override: None,
    }
}

fn message(
    session: &ChatSessionId,
    id: &str,
    role: ChatMessageRole,
    content: &str,
) -> AppendChatMessageInput {
    AppendChatMessageInput {
        id: ChatMessageId::new(id).unwrap(),
        org_id: org(),
        session_id: session.clone(),
        role,
        content: content.into(),
        model: None,
        status: ChatMessageStatus::Completed,
    }
}

fn queued(session: &ChatSessionId, name: &str) -> EnqueueChatTurnInput {
    EnqueueChatTurnInput {
        turn_id: ChatTurnId::new(format!("turn_{name}")).unwrap(),
        owner_message_id: ChatMessageId::new(format!("msg_{name}")).unwrap(),
        org_id: org(),
        session_id: session.clone(),
        mode: ChatTurnMode::Send,
        initial_status: ChatTurnStatus::Queued,
        content: format!("Check {name}"),
    }
}

fn completion(turn: &EnqueueChatTurnInput) -> CompleteChatTurnInput {
    CompleteChatTurnInput {
        org_id: org(),
        session_id: turn.session_id.clone(),
        turn_id: turn.turn_id.clone(),
        status: ChatTurnStatus::Completed,
        agent_message: None,
        checkpoint_ref: None,
        error_summary: None,
        mark_needs_attention: false,
    }
}

async fn chat_workspace_and_session_lifecycle(db: Store) -> Result<()> {
    let org = &org();
    let policy = create_product(&db, "app").await?;
    let project = create_project(&db, &policy, "main").await?;
    let mut input = NewChatSessionInput {
        scope_kind: ChatScopeKind::Project,
        product_id: Some(policy.product_id),
        project_id: Some(project.id),
        repository: Some("example/docs".into()),
        base_ref: Some("main".into()),
        ..chat("chat_release")
    };
    assert!(matches!(
        db.create_chat_session(&input).await,
        Err(OwnerError::Forbidden(_))
    ));
    input.repository = Some("example/app".into());
    let session = db.create_chat_session(&input).await?;
    let id = &session.id;
    assert!(matches!(
        db.create_chat_session(&input).await,
        Err(OwnerError::Conflict(_))
    ));
    assert!(db.get_chat_session(&other_org(), id).await?.is_none());
    assert!(
        db.list_chat_sessions_for_org(&other_org())
            .await?
            .is_empty()
    );

    db.set_chat_session_worktree_path(org, id, "/work/release")
        .await?;
    let edit = ChatSessionMutation {
        title: Some("Build notes".into()),
        pinned: Some(true),
        snoozed_until: Some(Some(timestamp())),
        ..Default::default()
    };
    db.mutate_chat_session(org, id, &edit).await?.unwrap();
    // Pinned sessions precede newer messages, then most recent activity wins.
    let older = db.create_chat_session(&chat("chat_zulu")).await?;
    if matches!(db.fixtures, Fixtures::Memory(_)) {
        wait_for_next_microsecond(older.last_message_at).await;
    }
    let newer = db.create_chat_session(&chat("chat_alpha")).await?;
    if let Fixtures::Postgres(repos) = &db.fixtures {
        set_postgres_order(
            repos,
            "UPDATE agent_chat_sessions SET created_at = $1, last_message_at = $1
             WHERE org_id = $2 AND id = $3",
            [id.as_str(), older.id.as_str(), newer.id.as_str()],
        )
        .await?;
    }
    let sessions = db.list_chat_sessions_for_org(org).await?;
    assert_eq!(
        sessions.iter().map(|s| &s.id).collect::<Vec<_>>(),
        [id, &newer.id, &older.id]
    );
    let saved = &sessions[0];
    assert_eq!(&saved.id, id);
    assert_eq!(saved.title, "Build notes");
    assert!(saved.pinned);
    assert_eq!(saved.snoozed_until, Some(timestamp()));
    assert_eq!(saved.repository, input.repository);
    assert_eq!(saved.base_ref, input.base_ref);
    assert_eq!(saved.worktree_path.as_deref(), Some("/work/release"));

    let owner = message(id, "msg_request", ChatMessageRole::Owner, "Ready?");
    let reply = message(id, "msg_reply", ChatMessageRole::Agent, "All   clear");
    let (_, first) = db.append_owner_chat_message(&owner).await?;
    assert!(matches!(
        db.append_owner_chat_message(&owner).await,
        Err(OwnerError::Conflict(_))
    ));
    let (updated, second) = db.append_agent_chat_reply(&reply).await?;
    assert_eq!((first.seq, second.seq), (1, 2));
    assert_eq!(updated.message_count, 2);
    assert_eq!(updated.last_message_preview.as_deref(), Some("All clear"));
    let stored = db.list_chat_messages_for_session(org, id).await?;
    assert_eq!(stored.len(), 2);
    // PostgreSQL persists microseconds. The append result can carry nanoseconds.
    for (saved, sent) in stored.iter().zip([first, second]) {
        assert_eq!(saved.id, sent.id);
        assert_eq!(saved.seq, sent.seq);
        assert_eq!(saved.role, sent.role);
        assert_eq!(saved.content, sent.content);
        assert_eq!(
            saved.created_at.timestamp_micros(),
            sent.created_at.timestamp_micros()
        );
    }

    let archive = ChatSessionMutation {
        status: Some(ChatSessionStatus::Archived),
        pinned: Some(false),
        snoozed_until: Some(None),
        ..Default::default()
    };
    db.mutate_chat_session(org, id, &archive).await?.unwrap();
    let archived = db.get_chat_session(org, id).await?.unwrap();
    assert_eq!(archived.status, ChatSessionStatus::Archived);
    assert!(!archived.pinned);
    assert_eq!(archived.snoozed_until, None);
    assert!(matches!(
        db.enqueue_chat_turn(&queued(id, "late")).await,
        Err(OwnerError::Conflict(_))
    ));
    Ok(())
}

async fn chat_turn_claims_and_interruptions(db: Store) -> Result<()> {
    let org = &org();
    let id = &db.create_chat_session(&chat("chat_queue")).await?.id;
    let first = queued(id, "first");
    let second = queued(id, "second");
    let third = queued(id, "third");
    for (turn, seq) in [(&first, 1), (&second, 2), (&third, 3)] {
        let (_, msg, saved) = db.enqueue_chat_turn(turn).await?;
        assert_eq!((msg.seq, saved.turn_seq), (seq, seq));
        assert_eq!(saved.owner_message_id, Some(msg.id));
        assert_eq!(saved.status, ChatTurnStatus::Queued);
    }
    assert!(matches!(
        db.enqueue_chat_turn(&first).await,
        Err(OwnerError::Conflict(_))
    ));
    let claimed = db
        .claim_next_queued_chat_turn(org, id)
        .await?
        .claimed
        .unwrap();
    assert_eq!(claimed.id, first.turn_id);
    assert_eq!(claimed.status, ChatTurnStatus::Running);
    assert!(claimed.started_at.is_some());
    assert!(
        db.claim_next_queued_chat_turn(org, id)
            .await?
            .claimed
            .is_none()
    );
    assert!(
        db.cancel_queued_chat_turn(org, id, &claimed.id, "Stop")
            .await?
            .is_none()
    );
    let reply = message(id, "msg_result", ChatMessageRole::Agent, "Build succeeded");
    let mut finish = CompleteChatTurnInput {
        agent_message: Some(reply.clone()),
        status: ChatTurnStatus::Running,
        ..completion(&first)
    };
    assert!(matches!(
        db.complete_chat_turn(&finish).await,
        Err(OwnerError::BadRequest(_))
    ));
    finish.status = ChatTurnStatus::Completed;
    assert!(db.requeue_claimed_chat_turn(&claimed).await?);
    let current = db
        .claim_next_queued_chat_turn(org, id)
        .await?
        .claimed
        .unwrap();
    assert!(matches!(
        db.complete_chat_turn_checked(&finish, false, Some(claimed.claim_generation))
            .await,
        Err(OwnerError::Conflict(_))
    ));
    assert_eq!(
        db.get_chat_turn(org, id, &claimed.id).await?.unwrap(),
        current
    );
    assert_eq!(db.list_chat_messages_for_session(org, id).await?.len(), 3);
    assert!(db.list_chat_events_since(org, id, 0).await?.is_empty());
    let (session, completed, inserted, event) = db
        .complete_chat_turn_checked(&finish, false, Some(current.claim_generation))
        .await?;
    assert_eq!(session.latest_event_seq, event.seq);
    assert_eq!(event.event_type, "turn_completed");
    assert_eq!(event.payload_json["final_text"], "Build succeeded");
    assert_eq!(db.list_chat_events_since(org, id, 0).await?, [event]);
    assert_eq!(completed.status, ChatTurnStatus::Completed);
    assert_eq!(completed.agent_message_id, Some(reply.id));
    assert!(completed.completed_at.is_some());
    assert_eq!(inserted.unwrap().seq, 4);
    finish.agent_message.as_mut().unwrap().id = ChatMessageId::new("msg_retry")?;
    assert!(matches!(
        db.complete_chat_turn(&finish).await,
        Err(OwnerError::Conflict(_))
    ));
    finish.turn_id = ChatTurnId::new("turn_missing")?;
    assert!(matches!(
        db.complete_chat_turn(&finish).await,
        Err(OwnerError::NotFound(_))
    ));
    assert_eq!(db.list_chat_messages_for_session(org, id).await?.len(), 4);

    let (cancelled, cancelled_event) = db
        .cancel_queued_chat_turn(org, id, &second.turn_id, "Stop")
        .await?
        .unwrap();
    assert_eq!(cancelled.status, ChatTurnStatus::Interrupted);
    assert_eq!(cancelled_event.event_type, "turn_interrupted");
    assert!(
        db.cancel_queued_chat_turn(org, id, &second.turn_id, "Retry")
            .await?
            .is_none()
    );
    assert!(matches!(
        db.complete_chat_turn(&completion(&second)).await,
        Err(OwnerError::Conflict(_))
    ));

    let archive = ChatSessionMutation {
        status: Some(ChatSessionStatus::Archived),
        ..Default::default()
    };
    db.mutate_chat_session(org, id, &archive).await?.unwrap();
    let interrupted = db.claim_next_queued_chat_turn(org, id).await?;
    assert!(interrupted.claimed.is_none());
    assert_eq!(interrupted.interrupted.len(), 1);
    let (archived, event) = interrupted.interrupted.into_iter().next().unwrap();
    assert_eq!(archived.id, third.turn_id);
    assert_eq!(archived.status, ChatTurnStatus::Interrupted);
    assert!(archived.error_summary.is_some());
    assert_eq!(event.event_type, "turn_interrupted");
    assert!(
        db.claim_next_queued_chat_turn(org, id)
            .await?
            .interrupted
            .is_empty()
    );
    assert!(db.list_active_chat_turns().await?.is_empty());
    let turns = db.list_chat_turns_for_session(org, id).await?;
    assert_eq!(turns, [completed, cancelled, archived]);
    Ok(())
}

// Keep the provider alive after acknowledging Stop so the other replica can
// attempt a claim in the exact window between interrupt delivery and exit.
#[derive(Default)]
struct PausedProvider {
    started: Notify,
    interrupted: Notify,
    release: Notify,
    /// Set when the result is already final, so an interrupt comes too late.
    finished: AtomicBool,
    stopped: AtomicBool,
}

#[async_trait::async_trait]
impl HarnessProvider for PausedProvider {
    fn runtime_kind(&self) -> RuntimeKind {
        RuntimeKind::Codex
    }

    fn descriptor(&self) -> HarnessProviderDescriptor {
        MockHarnessProvider::new(
            self.runtime_kind(),
            HarnessCapabilities {
                supports_interrupt: true,
                ..Default::default()
            },
        )
        .descriptor()
    }

    async fn run_turn(
        &self,
        req: ChatProviderTurnRequest,
        events: tokio::sync::mpsc::Sender<ChatTurnEvent>,
    ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
        if req.repository.is_some() {
            assert!(
                req.working_directory.is_some(),
                "checkpoint path must be active"
            );
        }
        self.started.notify_one();
        self.release.notified().await;
        let _ = events
            .send(ChatTurnEvent::DeltaText {
                delta: "late".into(),
            })
            .await;
        Ok(ChatProviderTurnOutput {
            final_text: Some("late".into()),
            new_handle: Some(json!({"thread":"late"})),
            model: None,
            interrupted: self.stopped.load(Ordering::SeqCst),
        })
    }

    async fn steer_turn(
        &self,
        _: &ChatSessionId,
        _: &ChatTurnId,
        _: &str,
    ) -> Result<(), ChatProviderError> {
        Err(ChatProviderError::UnsupportedCapability("steer"))
    }

    async fn interrupt_turn(
        &self,
        _: &ChatSessionId,
        _: &ChatTurnId,
        reason: &str,
    ) -> Result<(), ChatProviderError> {
        assert_eq!(reason, "Stop on peer");
        if self.finished.load(Ordering::SeqCst) {
            return Err(ChatProviderError::TurnNotRunning);
        }
        self.stopped.store(true, Ordering::SeqCst);
        self.interrupted.notify_one();
        Ok(())
    }
}

async fn start_paused_turn(
    db: &Store,
    engine: ChatRuntimeEngine,
) -> Result<(ChatRuntimeEngine, Arc<PausedProvider>)> {
    let config = Arc::new(ServerConfig::from_map(&Default::default())?);
    let owner = OwnerService::new(db.backend.clone(), config.clone());
    let provider = Arc::new(PausedProvider::default());
    let engine = engine.with_provider(provider.clone());
    engine
        .recover_stale_turns(
            &owner,
            &AuthService::in_memory(config),
            &WorkspaceAiService::unconfigured(),
        )
        .await?;
    tokio::time::timeout(Duration::from_secs(5), provider.started.notified()).await?;
    Ok((engine, provider))
}

async fn peer_stop_waits_for_provider_exit(db: Store) -> Result<()> {
    let org = &org();
    let id = &db.create_chat_session(&chat("chat_peer_stop")).await?.id;
    let first = queued(id, "live");
    let next = queued(id, "next");
    db.enqueue_chat_turn(&first).await?;
    db.enqueue_chat_turn(&next).await?;
    let peer: Arc<dyn OwnerBackend> = match &db.fixtures {
        Fixtures::Memory(memory) => memory.clone(),
        Fixtures::Postgres(repos) => Arc::new(PostgresOwnerBackend::new(repos.clone())),
    };
    let other_owner = OwnerService::new(
        peer.clone(),
        Arc::new(ServerConfig::from_map(&Default::default())?),
    );
    let ai = WorkspaceAiService::unconfigured();
    let engine = ChatRuntimeEngine::from_env_map(&Default::default())
        .with_heartbeat_interval(Duration::from_millis(25));
    let (engine, provider) = start_paused_turn(&db, engine).await?;
    let other = ChatRuntimeEngine::from_env_map(&Default::default());
    let response = other
        .interrupt_turn(
            &other_owner,
            &ai,
            Some(org.as_str()),
            id,
            &first.turn_id,
            InterruptChatTurnRequest {
                reason: Some("Stop on peer".into()),
            },
        )
        .await?;
    assert!(response.interrupt_requested);
    assert_eq!(response.turn.status, ChatTurnStatus::Running);
    let pending = peer.get_chat_turn(org, id, &first.turn_id).await?.unwrap();
    assert!(pending.interrupt_requested_at.is_some());
    let repeated = peer
        .request_chat_turn_interrupt(org, id, &first.turn_id, "duplicate")
        .await?;
    assert_eq!(
        repeated.interrupt_requested_at,
        pending.interrupt_requested_at
    );
    assert_eq!(repeated.interrupt_reason.as_deref(), Some("Stop on peer"));
    assert!(
        peer.claim_next_queued_chat_turn(org, id)
            .await?
            .claimed
            .is_none()
    );
    tokio::time::timeout(Duration::from_secs(5), provider.interrupted.notified()).await?;
    assert!(
        peer.claim_next_queued_chat_turn(org, id)
            .await?
            .claimed
            .is_none()
    );
    assert!(db.list_chat_events_since(org, id, 0).await?.is_empty());
    engine.shutdown();
    provider.release.notify_one();
    wait_for_worker_exit(&engine, id).await?;
    let stopped = peer.get_chat_turn(org, id, &first.turn_id).await?.unwrap();
    assert_eq!(stopped.status, ChatTurnStatus::Interrupted);
    assert_eq!(stopped.error_summary.as_deref(), Some("Stop on peer"));
    assert_eq!(
        db.list_chat_events_since(org, id, 0)
            .await?
            .last()
            .unwrap()
            .event_type,
        "turn_interrupted"
    );
    assert!(db.get_chat_runtime_handle(org, id).await?.is_none());
    let claimed = peer
        .claim_next_queued_chat_turn(org, id)
        .await?
        .claimed
        .unwrap();
    assert_eq!(claimed.id, next.turn_id);

    // Stop can also commit between the last renewal and a successful result.
    db.request_chat_turn_interrupt(org, id, &claimed.id, "last moment")
        .await?;
    let success = CompleteChatTurnInput {
        agent_message: Some(message(
            id,
            "msg_late",
            ChatMessageRole::Agent,
            "late reply",
        )),
        checkpoint_ref: Some("late checkpoint".into()),
        ..completion(&next)
    };
    let (_, stopped, reply, event) = peer
        .complete_chat_turn_checked(&success, false, Some(claimed.claim_generation))
        .await?;
    assert_eq!(stopped.status, ChatTurnStatus::Interrupted);
    assert!(reply.is_none() && stopped.checkpoint_ref.is_none());
    assert_eq!(event.payload_json["reason"], "last moment");
    Ok(())
}

async fn wait_for_worker_exit(engine: &ChatRuntimeEngine, id: &ChatSessionId) -> Result<()> {
    tokio::time::timeout(Duration::from_secs(5), async {
        while engine.try_acquire_legacy_session_slot(&org(), id).is_none() {
            tokio::task::yield_now().await;
        }
    })
    .await?;
    Ok(())
}

#[tokio::test]
async fn postgres_unavailable_lease_session_leaves_completion_for_recovery() -> Result<()> {
    run_postgres(async |db| {
        let Fixtures::Postgres(repos) = &db.fixtures else {
            unreachable!()
        };
        let id = &db.create_chat_session(&chat("chat_outage")).await?.id;
        let input = queued(id, "outage");
        db.enqueue_chat_turn(&input).await?;
        let (engine, provider) =
            start_paused_turn(&db, ChatRuntimeEngine::from_env_map(&Default::default())).await?;
        let claim = db.get_chat_turn(&org(), id, &input.turn_id).await?.unwrap();

        // Disconnect this fixture's lease session and keep its key unavailable
        // across the worker's completion retries by holding a recovery probe.
        let mut probe = repos.pool().begin().await?;
        let (key, disconnected): (i64, bool) = sqlx::query_as(
            "SELECT lease_owner, pg_terminate_backend(pid, 5000)
             FROM agent_chat_turns JOIN pg_locks
               ON ((classid::bigint << 32) | objid::bigint) = lease_owner
             WHERE locktype = 'advisory' AND objsubid = 1 AND pg_locks.mode = 'ExclusiveLock' AND granted
               AND database = (SELECT oid FROM pg_database WHERE datname = current_database())",
        )
        .fetch_one(&mut *probe)
        .await?;
        assert!(disconnected);
        sqlx::query("SELECT pg_advisory_xact_lock_shared($1)")
            .bind(key)
            .execute(&mut *probe)
            .await?;
        assert!(matches!(
            db.renew_chat_turn_lease(&claim).await,
            Err(OwnerError::ServiceUnavailable(_))
        ));
        engine.shutdown();
        provider.release.notify_one();
        wait_for_worker_exit(&engine, id).await?;
        probe.rollback().await?;
        let turn = db.get_chat_turn(&org(), id, &input.turn_id).await?.unwrap();
        assert_eq!(turn.status, ChatTurnStatus::Running);
        assert!(turn.agent_message_id.is_none() && turn.error_summary.is_none());
        let peer = PostgresOwnerBackend::new(repos.clone());
        let (_, recovered, _, event) = peer
            .complete_chat_turn_checked(
                &CompleteChatTurnInput {
                    status: ChatTurnStatus::Interrupted,
                    ..completion(&input)
                },
                true,
                None,
            )
            .await?;
        assert_eq!(recovered.status, ChatTurnStatus::Interrupted);
        assert_eq!(event.event_type, "turn_interrupted");
        Ok(())
    })
    .await
}

#[tokio::test]
async fn postgres_transient_completion_errors_never_replace_reply_with_failure() -> Result<()> {
    run_postgres(async |db| {
        let Fixtures::Postgres(repos) = &db.fixtures else {
            unreachable!()
        };
        // Sequence increments survive transaction rollback. A stripped Failed
        // fallback would bypass the trigger and incorrectly close the turn.
        sqlx::raw_sql(
            r#"
            CREATE SEQUENCE completion_attempts;
            CREATE FUNCTION reject_completion() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM nextval('completion_attempts');
                RAISE EXCEPTION 'temporary conflict' USING ERRCODE = '40001';
            END $$;
            CREATE TRIGGER reject_completion BEFORE UPDATE OF status ON agent_chat_turns
                FOR EACH ROW WHEN (NEW.status = 'completed')
                EXECUTE FUNCTION reject_completion();
        "#,
        )
        .execute(repos.pool())
        .await?;
        let id = &db.create_chat_session(&chat("chat_retry")).await?.id;
        let input = queued(id, "retry");
        db.enqueue_chat_turn(&input).await?;
        let (engine, provider) =
            start_paused_turn(&db, ChatRuntimeEngine::from_env_map(&Default::default())).await?;
        engine.shutdown();
        provider.release.notify_one();
        wait_for_worker_exit(&engine, id).await?;
        let attempts: i64 = sqlx::query_scalar("SELECT last_value FROM completion_attempts")
            .fetch_one(repos.pool())
            .await?;
        assert_eq!(attempts, 4);
        let turn = db.get_chat_turn(&org(), id, &input.turn_id).await?.unwrap();
        assert_eq!(turn.status, ChatTurnStatus::Running);
        assert!(turn.agent_message_id.is_none() && turn.error_summary.is_none());
        assert!(db.get_chat_runtime_handle(&org(), id).await?.is_none());
        assert_eq!(
            db.list_chat_messages_for_session(&org(), id).await?.len(),
            1
        );
        Ok(())
    })
    .await
}

/// Starts a paused turn in a repository session with a real worktree.
async fn start_paused_worktree_turn(
    db: &Store,
    name: &str,
) -> Result<(
    ChatRuntimeEngine,
    Arc<PausedProvider>,
    EnqueueChatTurnInput,
    tempfile::TempDir,
)> {
    let policy = create_product(db, "app").await?;
    let id = &db
        .create_chat_session(&NewChatSessionInput {
            scope_kind: ChatScopeKind::Product,
            product_id: Some(policy.product_id),
            repository: Some("example/app".into()),
            ..chat(&format!("chat_{name}"))
        })
        .await?
        .id;
    let root = tempfile::tempdir()?;
    let wt = root.path().join("checkout");
    std::fs::create_dir(&wt)?;
    for args in [
        vec!["init", "-q"],
        vec![
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.com",
            "commit",
            "-q",
            "--allow-empty",
            "-m",
            "initial",
        ],
    ] {
        assert!(
            std::process::Command::new("git")
                .current_dir(&wt)
                .args(args)
                .status()?
                .success()
        );
    }
    db.set_chat_session_worktree_path(&org(), id, wt.to_str().unwrap())
        .await?;
    let input = queued(id, name);
    db.enqueue_chat_turn(&input).await?;
    let engine =
        ChatRuntimeEngine::from_env_map(&Default::default()).with_worktree_manager(Arc::new(
            GitChatWorktreeManager::new(ChatWorktreeConfig::new(root.path().into())),
        ));
    let (engine, provider) = start_paused_turn(db, engine).await?;
    Ok((engine, provider, input, root))
}

async fn stop_on_same_replica(
    db: &Store,
    engine: &ChatRuntimeEngine,
    input: &EnqueueChatTurnInput,
) -> Result<()> {
    engine
        .interrupt_turn(
            &OwnerService::new(
                db.backend.clone(),
                Arc::new(ServerConfig::from_map(&Default::default())?),
            ),
            &WorkspaceAiService::unconfigured(),
            Some(org().as_str()),
            &input.session_id,
            &input.turn_id,
            InterruptChatTurnRequest {
                reason: Some("Stop on peer".into()),
            },
        )
        .await?;
    Ok(())
}

async fn stopped_provider_keeps_partial_checkpoint(db: Store) -> Result<()> {
    let org = &org();
    let (engine, provider, input, _root) = start_paused_worktree_turn(&db, "partial").await?;
    let id = &input.session_id;
    let claim = db.get_chat_turn(org, id, &input.turn_id).await?.unwrap();
    stop_on_same_replica(&db, &engine, &input).await?;
    // The same-replica Stop is durable, so neither shutdown nor a late result can undo it.
    let pending = db.get_chat_turn(org, id, &input.turn_id).await?.unwrap();
    assert!(pending.interrupt_requested_at.is_some());
    assert_eq!(pending.interrupt_reason.as_deref(), Some("Stop on peer"));
    assert!(!db.requeue_claimed_chat_turn(&claim).await?);
    provider.release.notify_one();
    wait_for_worker_exit(&engine, id).await?;
    let stopped = db.get_chat_turn(org, id, &input.turn_id).await?.unwrap();
    assert_eq!(stopped.status, ChatTurnStatus::Interrupted);
    assert!(stopped.agent_message_id.is_some());
    let checkpoint = GitChatWorktreeManager::checkpoint_ref_name(id, stopped.turn_seq);
    assert_eq!(stopped.checkpoint_ref.as_deref(), Some(checkpoint.as_str()));
    let events = db.list_chat_events_since(org, id, 0).await?;
    assert_eq!(
        events
            .iter()
            .map(|event| event.event_type.as_str())
            .collect::<Vec<_>>(),
        ["delta_text", "checkpoint_created", "turn_interrupted"]
    );
    assert_eq!(events[1].payload_json["checkpoint_ref"], checkpoint);
    Ok(())
}

async fn same_replica_stop_discards_finished_result(db: Store) -> Result<()> {
    stop_discards_finished_result(db, true).await
}

async fn peer_stop_discards_finished_result(db: Store) -> Result<()> {
    stop_discards_finished_result(db, false).await
}

/// The provider never stopped, so nothing it produced may outlive the Stop.
async fn stop_discards_finished_result(db: Store, same_replica: bool) -> Result<()> {
    let org = &org();
    let (engine, provider, input, root) = start_paused_worktree_turn(&db, "finished").await?;
    let id = &input.session_id;
    provider.finished.store(true, Ordering::SeqCst);
    if same_replica {
        stop_on_same_replica(&db, &engine, &input).await?;
    } else {
        // The worker learns about this Stop only when it confirms the claim to checkpoint.
        db.request_chat_turn_interrupt(org, id, &input.turn_id, "Stop on peer")
            .await?;
    }
    provider.release.notify_one();
    wait_for_worker_exit(&engine, id).await?;
    let stopped = db.get_chat_turn(org, id, &input.turn_id).await?.unwrap();
    assert_eq!(stopped.status, ChatTurnStatus::Interrupted);
    assert_eq!(stopped.error_summary.as_deref(), Some("Stop on peer"));
    assert!(stopped.agent_message_id.is_none() && stopped.checkpoint_ref.is_none());
    assert_eq!(
        db.list_chat_messages_for_session(org, id).await?.len(),
        1,
        "only the owner message remains"
    );
    assert!(db.get_chat_runtime_handle(org, id).await?.is_none());
    let events = db.list_chat_events_since(org, id, 0).await?;
    assert_eq!(
        events
            .iter()
            .map(|event| event.event_type.as_str())
            .collect::<Vec<_>>(),
        ["delta_text", "turn_interrupted"]
    );
    assert!(events[1].payload_json["partial_text"].is_null());
    assert_no_checkpoint_refs(&root)
}

fn assert_no_checkpoint_refs(root: &tempfile::TempDir) -> Result<()> {
    let refs = std::process::Command::new("git")
        .current_dir(root.path().join("checkout"))
        .args(["for-each-ref", "refs/dispatch/checkpoints"])
        .output()?;
    assert!(refs.status.success() && refs.stdout.is_empty());
    Ok(())
}

async fn stale_provider_cannot_mutate_session(db: Store) -> Result<()> {
    let org = &org();
    let (engine, provider, input, root) = start_paused_worktree_turn(&db, "stale").await?;
    let id = &input.session_id;
    // A different worker wins between the dispatch check and the next heartbeat.
    let (_, _, _, terminal) = db
        .complete_chat_turn(&CompleteChatTurnInput {
            status: ChatTurnStatus::Interrupted,
            ..completion(&input)
        })
        .await?;
    let winner = AgentChatRuntimeHandleRecord {
        org_id: org.clone(),
        session_id: id.clone(),
        runtime_kind: RuntimeKind::Codex,
        handle_json: json!({"thread":"winner"}),
        updated_at: timestamp(),
    };
    db.upsert_chat_runtime_handle(&winner).await?;
    provider.release.notify_one();
    wait_for_worker_exit(&engine, id).await?;
    assert_eq!(db.get_chat_runtime_handle(org, id).await?, Some(winner));
    assert_eq!(db.list_chat_events_since(org, id, 0).await?, [terminal]);
    assert_no_checkpoint_refs(&root)
}

async fn chat_turn_claims_have_one_winner(db: Store) -> Result<()> {
    let org = &org();
    db.warm_connections().await?;
    // Create sessions in reverse order and give their turns reverse-lexical IDs.
    let mut expected = Vec::new();
    for round in (0..RACE_ROUNDS).rev() {
        let session = db
            .create_chat_session(&chat(&format!("chat_{round:02}")))
            .await?;
        let id = &session.id;
        let first = queued(id, &format!("zulu_{round}"));
        let second = queued(id, &format!("middle_{round}"));
        let third = queued(id, &format!("alpha_{round}"));
        for turn in [&first, &second, &third] {
            db.enqueue_chat_turn(turn).await?;
        }

        let (left, right) = tokio::join!(
            db.claim_next_queued_chat_turn(org, id),
            db.claim_next_queued_chat_turn(org, id)
        );
        let (left, right) = (left?, right?);
        assert!(left.interrupted.is_empty() && right.interrupted.is_empty());
        let winner = left
            .claimed
            .xor(right.claimed)
            .expect("expected exactly one chat claim");
        assert_eq!(winner.id, first.turn_id);
        assert_eq!(winner.status, ChatTurnStatus::Running);
        expected.push([
            (first.turn_id, ChatTurnStatus::Running),
            (second.turn_id, ChatTurnStatus::Queued),
            (third.turn_id, ChatTurnStatus::Queued),
        ]);
    }
    assert_eq!(
        db.list_active_chat_turns()
            .await?
            .into_iter()
            .map(|turn| (turn.id, turn.status))
            .collect::<Vec<_>>(),
        expected.into_iter().rev().flatten().collect::<Vec<_>>()
    );
    Ok(())
}

async fn chat_replay_and_read_watermarks(db: Store) -> Result<()> {
    let org = &org();
    let session = db.create_chat_session(&chat("chat_replay")).await?;
    let id = &session.id;
    assert_eq!((session.latest_event_seq, session.last_read_seq), (0, 0));
    let turn = queued(id, "build");
    db.enqueue_chat_turn(&turn).await?;
    db.claim_next_queued_chat_turn(org, id)
        .await?
        .claimed
        .unwrap();
    let steps = [
        (1, "turn_started"),
        (2, "delta_text"),
        (3, "tool_call"),
        (4, "delta_text"),
    ];
    for (seq, kind) in steps {
        let event = db
            .append_chat_event(&AppendChatEventInput {
                org_id: org.clone(),
                session_id: id.clone(),
                turn_id: Some(turn.turn_id.clone()),
                event_type: kind.into(),
                payload_json: json!({"step": seq}),
                mark_needs_attention: true,
            })
            .await?;
        assert_eq!(event.seq, seq);
        let saved = db.get_chat_session(org, id).await?.unwrap();
        assert_eq!((saved.latest_event_seq, saved.last_read_seq), (seq, 0));
    }
    let events = db.list_chat_events_since(org, id, 0).await?;
    assert_eq!(events.len(), steps.len());
    for (event, (seq, kind)) in events.iter().zip(steps) {
        assert_eq!((event.seq, event.event_type.as_str()), (seq, kind));
        assert_eq!(event.turn_id.as_ref(), Some(&turn.turn_id));
        assert_eq!(event.payload_json, json!({"step": seq}));
    }
    assert_eq!(db.list_chat_events_since(org, id, 1).await?, events[1..]);
    assert!(
        db.list_chat_events_since(&other_org(), id, 0)
            .await?
            .is_empty()
    );
    let (active, high) = db.list_chat_events_since_filtered(org, id, 1, true).await?;
    assert_eq!(active, events[1..]);
    assert_eq!(high, 4);
    let (_, _, _, terminal) = db.complete_chat_turn(&completion(&turn)).await?;
    assert_eq!(terminal.event_type, "turn_completed");
    let (history, high) = db.list_chat_events_since_filtered(org, id, 1, true).await?;
    assert_eq!(history, [events[2].clone(), terminal.clone()]);
    assert_eq!(high, 5);
    assert!(db.list_chat_events_since(org, id, high).await?.is_empty());
    let mut events = events;
    events.push(terminal);
    assert_eq!(
        db.list_chat_events_since_filtered(org, id, 0, false)
            .await?,
        (events, high)
    );

    for (requested, expected) in [(Some(2), 2), (Some(1), 2), (Some(99), high), (None, high)] {
        let read = db
            .mark_chat_session_read(org, id, requested)
            .await?
            .unwrap();
        assert_eq!(
            (read.latest_event_seq, read.last_read_seq),
            (high, expected)
        );
        assert_eq!(read.needs_attention, expected < high);
    }
    // A read past the tail must not silently acknowledge the next event.
    let mut next = AppendChatEventInput {
        org_id: org.clone(),
        session_id: id.clone(),
        turn_id: Some(ChatTurnId::new("turn_missing")?),
        event_type: "delta_text".into(),
        payload_json: json!({"delta": "trailing"}),
        mark_needs_attention: true,
    };
    assert!(matches!(
        db.append_chat_event(&next).await,
        Err(OwnerError::NotFound(_))
    ));
    next.turn_id = Some(turn.turn_id);
    for kind in ["delta_text", "approval_requested", "checkpoint_created"] {
        next.event_type = kind.into();
        assert!(matches!(
            db.append_chat_event(&next).await,
            Err(OwnerError::Conflict("chat turn is already finalized"))
        ));
    }
    assert!(db.list_chat_events_since(org, id, high).await?.is_empty());
    next.turn_id = None;
    next.event_type = "question_requested".into();
    let session_event = db.append_chat_event(&next).await?;
    assert_eq!(session_event.seq, high + 1);
    assert_eq!(
        db.list_chat_events_since_filtered(org, id, high, true)
            .await?,
        (vec![session_event], high + 1)
    );
    let unread = db.get_chat_session(org, id).await?.unwrap();
    assert_eq!(
        (unread.latest_event_seq, unread.last_read_seq),
        (high + 1, high)
    );
    assert!(unread.needs_attention);
    let read = db.mark_chat_session_read(org, id, None).await?.unwrap();
    assert_eq!(read.last_read_seq, high + 1);
    assert!(!read.needs_attention);
    Ok(())
}

async fn chat_pagination_and_runtime_handles(db: Store) -> Result<()> {
    let org = &org();
    let id = &db.create_chat_session(&chat("chat_pages")).await?.id;
    for name in ["zulu", "bravo", "alpha", "delta"] {
        db.enqueue_chat_turn(&queued(id, name)).await?;
    }
    for (before, expected, more) in [
        (None, vec![3, 4], true),
        (Some(4), vec![2, 3], true),
        (Some(3), vec![1, 2], false),
        (Some(1), vec![], false),
    ] {
        let (messages, has_more) = db.list_chat_messages_page(org, id, 2, before).await?;
        assert_eq!(messages.iter().map(|m| m.seq).collect::<Vec<_>>(), expected);
        assert_eq!(has_more, more);
        let (turns, has_more) = db.list_chat_turns_page(org, id, 2, before).await?;
        assert_eq!(
            turns.iter().map(|t| t.turn_seq).collect::<Vec<_>>(),
            expected
        );
        assert_eq!(has_more, more);
        for (turn, message) in turns.iter().zip(messages) {
            assert_eq!(turn.owner_message_id, Some(message.id));
        }
    }

    let mut handle = AgentChatRuntimeHandleRecord {
        org_id: org.clone(),
        session_id: id.clone(),
        runtime_kind: RuntimeKind::Codex,
        handle_json: json!({"thread": "one"}),
        updated_at: timestamp(),
    };
    db.upsert_chat_runtime_handle(&handle).await?;
    handle.handle_json = json!({"thread": "two"});
    handle.updated_at += TimeDelta::seconds(1);
    db.upsert_chat_runtime_handle(&handle).await?;
    let invalid = AgentChatRuntimeHandleRecord {
        handle_json: json!([]),
        ..handle.clone()
    };
    assert!(matches!(
        db.upsert_chat_runtime_handle(&invalid).await,
        Err(OwnerError::BadRequest(_))
    ));
    assert!(!db.delete_chat_runtime_handle(&other_org(), id).await?);
    assert_eq!(db.get_chat_runtime_handle(org, id).await?, Some(handle));
    assert!(db.delete_chat_runtime_handle(org, id).await?);
    assert!(!db.delete_chat_runtime_handle(org, id).await?);
    assert!(db.get_chat_runtime_handle(org, id).await?.is_none());
    Ok(())
}

async fn chat_attention_after_approval_and_question(db: Store) -> Result<()> {
    let org = &org();
    let id = &db.create_chat_session(&chat("chat_attention")).await?.id;
    let event = |kind: &str| AppendChatEventInput {
        org_id: org.clone(),
        session_id: id.clone(),
        turn_id: None,
        event_type: kind.into(),
        payload_json: json!({"approved": true}),
        mark_needs_attention: true,
    };
    let request = db.append_chat_event(&event("approval_requested")).await?;
    let resolved = db.append_chat_event(&event("approval_resolved")).await?;
    let policy = create_product(&db, "app").await?;
    let other = approval_card(&policy, "other")?;
    db.create_decision_card_with_metadata(&other, &json!({"chat_approval":{"session_id":id}}))
        .await?;
    let waiting = db
        .clear_chat_session_attention_after_approval(org, id, request.seq, resolved.seq)
        .await?
        .unwrap();
    assert_eq!(
        (waiting.last_read_seq, waiting.pending_approval_count),
        (2, 1)
    );
    assert!(waiting.needs_attention);
    let waiting = db
        .clear_chat_session_attention_if_idle(org, id, resolved.seq)
        .await?
        .unwrap();
    assert!(waiting.needs_attention);
    db.resolve_decision_card_atomic(org, other.id(), &accept())
        .await?;
    let cleared = db
        .clear_chat_session_attention_after_approval(org, id, request.seq, resolved.seq)
        .await?
        .unwrap();
    assert_eq!((cleared.last_read_seq, cleared.latest_event_seq), (2, 2));
    assert_eq!(cleared.pending_approval_count, 0);
    assert!(!cleared.needs_attention);

    // A concurrent failure must remain unread, even after the approval is resolved.
    let request = db.append_chat_event(&event("approval_requested")).await?;
    db.append_chat_event(&event("turn_failed")).await?;
    let resolved = db.append_chat_event(&event("approval_resolved")).await?;
    let active = db
        .clear_chat_session_attention_after_approval(org, id, request.seq, resolved.seq)
        .await?
        .unwrap();
    assert_eq!((active.last_read_seq, active.latest_event_seq), (2, 5));
    assert!(active.needs_attention);
    let unread = db
        .clear_chat_session_attention_if_idle(org, id, resolved.seq)
        .await?
        .unwrap();
    assert!(unread.needs_attention);
    assert_eq!(unread.last_read_seq, 2);
    db.mark_chat_session_read(org, id, None).await?;

    let question = db
        .create_agent_question(chat_question(id, "question_attention"))
        .await?;
    let asked = db.append_chat_event(&event("question_requested")).await?;
    let pending = db
        .clear_chat_session_attention_if_idle(org, id, asked.seq)
        .await?
        .unwrap();
    assert_eq!(pending.pending_question_count, 1);
    assert!(pending.needs_attention);
    db.answer_agent_question_atomic(org, &question.id, answers("2.0"), None, "reviewer", None)
        .await?
        .unwrap();
    let answered = db.append_chat_event(&event("question_answered")).await?;
    let idle = db
        .clear_chat_session_attention_if_idle(org, id, answered.seq)
        .await?
        .unwrap();
    assert_eq!(idle.pending_question_count, 0);
    assert_eq!((idle.last_read_seq, idle.latest_event_seq), (5, 7));
    assert!(!idle.needs_attention);
    db.append_chat_event(&event("approval_requested")).await?;
    let newer = db
        .clear_chat_session_attention_if_idle(org, id, answered.seq)
        .await?
        .unwrap();
    assert_eq!(newer.last_read_seq, 5);
    assert!(newer.needs_attention);
    assert_eq!(db.get_chat_session(org, id).await?, Some(newer));
    Ok(())
}

fn participant(room: &RoomId, agent_id: AgentId) -> CommsParticipantRecord {
    CommsParticipantRecord {
        room_id: room.clone(),
        agent_id,
        org_id: org(),
        invited_by_agent_id: None,
        invited_by_owner: true,
        joined_at: timestamp(),
    }
}

async fn create_room(db: &Store, turn_limit: i32) -> Result<RoomId> {
    create_named_room(db, "room_build", 0, turn_limit, timestamp()).await
}

async fn create_named_room(
    db: &Store,
    name: &str,
    turn_count: i32,
    turn_limit: i32,
    updated_at: DateTime<Utc>,
) -> Result<RoomId> {
    let id = RoomId::new(name)?;
    let input = NewCommsRoomInput {
        room: CommsRoomRecord {
            id: id.clone(),
            org_id: org(),
            title: "Build review".into(),
            topic: "Ready to ship?".into(),
            kind: CommsRoomKind::IntraTeam,
            status: CommsRoomStatus::Active,
            pause_reason: None,
            created_by_agent_id: None,
            created_by_owner: true,
            parent_chat_session_id: None,
            product_id: None,
            project_id: None,
            ticket_id: None,
            turn_count,
            turn_limit,
            escalation_card_id: None,
            created_at: timestamp(),
            updated_at,
            closed_at: None,
        },
        participants: vec![participant(&id, agent())],
    };
    let (room, members) = db.create_comms_room(&input).await?;
    assert_eq!(room, input.room);
    assert_eq!(members, input.participants);
    Ok(id)
}

fn mentions(
    room: &RoomId,
    name: &str,
    targets: &[AgentId],
) -> (AppendCommsMessageInput, Vec<EnqueueCommsTurnInput>) {
    let msg = AppendCommsMessageInput {
        id: RoomMessageId::new(format!("msg_{name}")).unwrap(),
        org_id: org(),
        room_id: room.clone(),
        sender_kind: CommsMessageSenderKind::Owner,
        sender_agent_id: None,
        turn_id: None,
        content: format!("Please review {name}"),
        mentioned_agent_ids: targets.to_vec(),
        model: None,
        tool_summary_json: None,
        resume_from_owner_input: false,
        expected_escalation_card_id: None,
        require_no_escalation_card: false,
        allow_non_active_for_close: false,
        delivery_events: vec![CommsRoomEventSeed::MessagePosted { sender_name: None }],
    };
    let turns = targets
        .iter()
        .map(|target| EnqueueCommsTurnInput {
            id: RoomTurnId::new(format!("turn_{name}_{target}")).unwrap(),
            org_id: org(),
            room_id: room.clone(),
            target_agent_id: target.clone(),
            triggered_by_message_id: msg.id.clone(),
        })
        .collect();
    (msg, turns)
}

async fn comms_room_order_and_cross_team_upgrade(db: Store) -> Result<()> {
    let org = &org();
    let beta = create_named_room(&db, "room_beta", 0, 5, timestamp()).await?;
    let alpha = create_named_room(&db, "room_alpha", 0, 5, timestamp()).await?;
    let recent =
        create_named_room(&db, "room_zulu", 0, 5, timestamp() + TimeDelta::seconds(1)).await?;
    let rooms = db.list_comms_rooms_for_org(org, None, 10).await?;
    assert_eq!(
        rooms.iter().map(|r| &r.id).collect::<Vec<_>>(),
        [&recent, &alpha, &beta]
    );
    assert_eq!(db.list_comms_rooms_for_org(org, None, 2).await?, rooms[..2]);
    db.pause_comms_room(org, &recent, CommsRoomStatus::Paused, "Review", None)
        .await?
        .unwrap();
    assert_eq!(
        db.list_comms_rooms_for_org(org, Some(CommsRoomStatus::Active), 1)
            .await?,
        rooms[1..2]
    );

    let (mut msg, turns) = mentions(&alpha, "outside", &[agent()]);
    msg.sender_kind = CommsMessageSenderKind::Agent;
    msg.sender_agent_id = Some(lead());
    assert!(matches!(
        db.append_comms_message_and_enqueue_turns(&msg, &turns)
            .await,
        Err(OwnerError::Forbidden(_))
    ));
    assert!(db.list_comms_messages(org, &alpha).await?.is_empty());
    assert!(db.list_comms_turns(org, &alpha).await?.is_empty());
    assert!(db.list_comms_events(org, &alpha, 0).await?.is_empty());

    let move_team = AgentConfigMutation {
        team_id: Some(second_team()),
        ..Default::default()
    };
    assert!(db.mutate_agent_config(org, &lead(), &move_team).await?);
    db.add_comms_participant(&participant(&alpha, lead()), true)
        .await?;
    assert_eq!(
        db.get_comms_room(org, &alpha).await?.unwrap().kind,
        CommsRoomKind::CrossTeam
    );
    let posted = db
        .append_comms_message_and_enqueue_turns(&msg, &turns)
        .await?;
    assert_eq!(posted.message.seq, 1);
    assert_eq!(posted.message.sender_agent_id, Some(lead()));
    Ok(())
}

async fn comms_claims_oldest_mention_and_queues_follow_up(db: Store) -> Result<()> {
    let org = &org();
    let room = &create_room(&db, 5).await?;
    db.add_comms_participant(&participant(room, lead()), false)
        .await?;
    // Reverse lexical order so sorting by ID alone cannot pass.
    let (first, oldest) = mentions(room, "zulu", &[lead()]);
    let (second, next) = mentions(room, "alpha", &[agent()]);
    let posted = db
        .append_comms_message_and_enqueue_turns(&first, &oldest)
        .await?;
    if matches!(db.fixtures, Fixtures::Memory(_)) {
        wait_for_next_microsecond(posted.enqueued_turns[0].created_at).await;
    }
    db.append_comms_message_and_enqueue_turns(&second, &next)
        .await?;
    if let Fixtures::Postgres(repos) = &db.fixtures {
        set_postgres_order(
            repos,
            "UPDATE agent_comms_turns SET created_at = $1 WHERE org_id = $2 AND id = $3",
            [oldest[0].id.as_str(), next[0].id.as_str()],
        )
        .await?;
    }
    let turns = db.list_comms_turns(org, room).await?;
    assert_eq!(
        turns.iter().map(|t| &t.id).collect::<Vec<_>>(),
        [&oldest[0].id, &next[0].id]
    );
    assert!(turns[0].created_at < turns[1].created_at);
    assert_eq!(db.list_active_comms_turns().await?, turns);

    let (follow_up, later) = mentions(room, "omega", &[lead()]);
    for (index, expected) in [&oldest[0], &next[0], &later[0]].into_iter().enumerate() {
        let ClaimNextCommsTurnResult::Claimed { turn, .. } =
            db.claim_next_queued_comms_turn(org, room).await?
        else {
            panic!("expected queued turn {}", expected.id);
        };
        assert_eq!(turn.id, expected.id);
        assert_eq!(
            turn.triggered_by_message_id,
            expected.triggered_by_message_id
        );
        assert_eq!(turn.status, CommsTurnStatus::Running);
        if index == 0 {
            let posted = db
                .append_comms_message_and_enqueue_turns(&follow_up, &later)
                .await?;
            assert_eq!(posted.enqueued_turns.len(), 1);
            assert_eq!(posted.enqueued_turns[0].id, later[0].id);
            assert_eq!(posted.enqueued_turns[0].status, CommsTurnStatus::Queued);
            assert_eq!(posted.room.turn_count, 1);
            let (repeat, duplicate) = mentions(room, "repeat", &[lead()]);
            assert!(
                db.append_comms_message_and_enqueue_turns(&repeat, &duplicate)
                    .await?
                    .enqueued_turns
                    .is_empty()
            );
        }
        db.complete_comms_turn(&CompleteCommsTurnInput {
            org_id: org.clone(),
            room_id: room.clone(),
            turn_id: turn.id,
            status: CommsTurnStatus::Completed,
            error_message: None,
        })
        .await?
        .unwrap();
    }
    assert!(matches!(
        db.claim_next_queued_comms_turn(org, room).await?,
        ClaimNextCommsTurnResult::Empty
    ));
    Ok(())
}

fn escalation(room: &RoomId, card: Option<DecisionCard>) -> EscalateCommsRoomInput {
    EscalateCommsRoomInput {
        org_id: org(),
        room_id: room.clone(),
        pause_reason: "Owner review".into(),
        decision_card: card,
        inbox_metadata: json!({"comms_room_id": room}),
    }
}

async fn comms_escalation_and_owner_resume(db: Store) -> Result<()> {
    let org = &org();
    let policy = create_product(&db, "app").await?;
    let room = &create_named_room(&db, "room_review", 1, 1, timestamp()).await?;
    let direct = db.escalate_comms_room(&escalation(room, None)).await?;
    assert_eq!(direct.room.status, CommsRoomStatus::NeedsOwnerInput);
    assert!(direct.escalation_card_id.is_none());
    assert!(db.revert_comms_room_direct_escalation(org, room).await?);
    assert!(!db.revert_comms_room_direct_escalation(org, room).await?);
    let reverted = db.get_comms_room(org, room).await?.unwrap();
    assert_eq!(reverted.status, CommsRoomStatus::Active);
    assert!(reverted.pause_reason.is_none());

    let (msg, turns) = mentions(room, "before", &[agent()]);
    db.append_comms_message_and_enqueue_turns(&msg, &turns)
        .await?;
    let card = approval_card(&policy, "review")?;
    let input = escalation(room, Some(card.clone()));
    let escalated = db.escalate_comms_room(&input).await?;
    assert!(!escalated.already_escalated);
    assert_eq!(escalated.room.status, CommsRoomStatus::NeedsOwnerInput);
    assert_eq!(escalated.escalation_card_id.as_ref(), Some(card.id()));
    assert_eq!(
        escalated.room.pause_reason.as_ref(),
        Some(&input.pause_reason)
    );
    assert_eq!(
        db.list_comms_turns(org, room).await?[0].status,
        CommsTurnStatus::Cancelled
    );
    assert!(db.escalate_comms_room(&input).await?.already_escalated);
    assert!(!db.revert_comms_room_direct_escalation(org, room).await?);
    let saved = db.get_decision_card_record(org, card.id()).await?.unwrap();
    assert_eq!(saved.card, card);
    assert_eq!(saved.inbox_metadata, input.inbox_metadata);

    let (mut reply, turns) = mentions(room, "resume", &[agent()]);
    reply.resume_from_owner_input = true;
    reply.delivery_events.insert(
        0,
        CommsRoomEventSeed::RoomResumed {
            resumed_by: "owner".into(),
            decision_card_id: card.id().clone(),
        },
    );
    for expected in [None, Some(DecisionCardId::new("card_stale")?)] {
        reply.require_no_escalation_card = expected.is_none();
        reply.expected_escalation_card_id = expected;
        assert!(matches!(
            db.append_comms_message_and_enqueue_turns(&reply, &turns)
                .await,
            Err(OwnerError::Conflict(COMMS_ERR_ESCALATION_CARD_MISMATCH))
        ));
    }
    assert_eq!(db.get_comms_room(org, room).await?, Some(escalated.room));
    assert_eq!(db.list_comms_messages(org, room).await?.len(), 1);
    assert_eq!(db.list_comms_events(org, room, 0).await?.len(), 1);

    db.resolve_decision_card_atomic(org, card.id(), &accept())
        .await?;
    reply.require_no_escalation_card = false;
    reply.expected_escalation_card_id = Some(card.id().clone());
    let resumed = db
        .append_comms_message_and_enqueue_turns(&reply, &turns)
        .await?;
    assert!(resumed.resumed_from_owner_input);
    assert_eq!(resumed.room.status, CommsRoomStatus::Active);
    assert_eq!(
        resumed.room.turn_limit,
        1 + COMMS_ROOM_CONTINUE_TURN_INCREMENT
    );
    assert_eq!(resumed.room.turn_count, 1);
    assert!(resumed.room.escalation_card_id.is_none() && resumed.room.pause_reason.is_none());
    assert_eq!(resumed.message.seq, 2);
    assert_eq!(resumed.enqueued_turns[0].id, turns[0].id);
    assert_eq!(
        resumed
            .persisted_events
            .iter()
            .map(|e| e.event_type.as_str())
            .collect::<Vec<_>>(),
        ["room_resumed", "message_posted"]
    );
    assert_eq!(
        db.list_comms_events(org, room, 1).await?,
        resumed.persisted_events
    );
    assert_eq!(db.get_comms_room(org, room).await?, Some(resumed.room));
    Ok(())
}

async fn closing_room_supersedes_escalations_except_unknown_holds(db: Store) -> Result<()> {
    let org = &org();
    let policy = create_product(&db, "app").await?;
    let room = &create_room(&db, 5).await?;
    let direct = approval_card(&policy, "room")?;
    let escalated = db
        .escalate_comms_room(&escalation(room, Some(direct.clone())))
        .await?;
    assert_eq!(
        escalated.room.escalation_card_id.as_ref(),
        Some(direct.id())
    );

    // Closing also visits cards linked only through dismissed room questions.
    let linked = approval_card(&policy, "question")?;
    let hold = DecisionCard::new(
        DecisionCardId::new("card_hold")?,
        org.clone(),
        policy.product_id,
        "Check execution",
        DecisionCardKind::EscalationHoldResolution {
            execution_id: Some(ExecutionId::new("exec_build")?),
            reason: "Lost heartbeat".into(),
            is_unknown_outcome_hold: true,
        },
    )?;
    for card in [&linked, &hold] {
        db.create_decision_card_with_metadata(card, &json!({"comms_room_id": room}))
            .await?;
        db.create_agent_question(CreateAgentQuestionRecord {
            escalation_card_id: Some(card.id().clone()),
            ..room_question(room, &format!("question_{}", card.id()))
        })
        .await?;
    }
    let pending = db.get_decision_card_record(org, hold.id()).await?.unwrap();
    let closed = db.close_comms_room(org, room).await?.unwrap();
    assert_eq!(closed.room.status, CommsRoomStatus::Closed);
    assert!(closed.room.escalation_card_id.is_none());
    assert_eq!(closed.dismissed_questions.len(), 2);
    assert!(
        closed
            .dismissed_questions
            .iter()
            .all(|q| q.status == AgentQuestionStatus::Dismissed)
    );
    for card in [&direct, &linked] {
        let saved = db.get_decision_card_record(org, card.id()).await?.unwrap();
        let resolution = saved.card.resolution().unwrap();
        assert_eq!(
            resolution.resolution,
            DecisionResolution::Superseded {
                reason: "Room closed".into(),
            }
        );
        assert_eq!(
            resolution.resolved_by,
            Some(DecisionActor::operator("system")?)
        );
        assert!(saved.resolved_at.is_some());
        assert_eq!(saved.inbox_metadata["resolution_note"], "Room closed");
    }
    assert_eq!(
        db.get_decision_card_record(org, hold.id()).await?,
        Some(pending)
    );
    assert_eq!(db.list_pending_decision_cards(org).await?, [hold]);
    Ok(())
}

async fn comms_membership_and_room_lifecycle(db: Store) -> Result<()> {
    let org = &org();
    let id = &create_room(&db, 10).await?;
    let invited = participant(id, lead());
    db.add_comms_participant(&invited, false).await?;
    assert!(matches!(
        db.add_comms_participant(&invited, true).await,
        Err(OwnerError::Conflict(_))
    ));
    assert_eq!(
        db.get_comms_room(org, id).await?.unwrap().kind,
        CommsRoomKind::IntraTeam
    );
    assert_eq!(db.list_comms_participants(org, id).await?.len(), 2);
    assert!(
        db.list_comms_rooms_for_org(&other_org(), None, 10)
            .await?
            .is_empty()
    );

    let paused = db
        .pause_comms_room(org, id, CommsRoomStatus::Paused, "Review", None)
        .await?
        .unwrap();
    assert_eq!(paused.pause_reason.as_deref(), Some("Review"));
    assert_eq!(
        db.list_comms_rooms_for_org(org, Some(CommsRoomStatus::Paused), 10)
            .await?,
        [paused]
    );
    assert!(
        db.list_comms_rooms_for_org(org, Some(CommsRoomStatus::Active), 10)
            .await?
            .is_empty()
    );
    let (msg, turns) = mentions(id, "release", &[lead(), agent()]);
    assert!(matches!(
        db.append_comms_message_and_enqueue_turns(&msg, &turns)
            .await,
        Err(OwnerError::Conflict(_))
    ));
    assert!(db.list_comms_messages(org, id).await?.is_empty());
    assert!(matches!(
        db.claim_next_queued_comms_turn(org, id).await?,
        ClaimNextCommsTurnResult::NotActive
    ));
    let resumed = db.continue_comms_room(org, id, 5).await?.unwrap();
    assert_eq!(
        (resumed.status, resumed.turn_limit),
        (CommsRoomStatus::Active, 10)
    );
    assert!(resumed.pause_reason.is_none());
    db.append_comms_message_and_enqueue_turns(&msg, &turns)
        .await?;

    // Reassignment removes the participant and cancels only their queued work.
    let move_team = AgentConfigMutation {
        team_id: Some(second_team()),
        ..Default::default()
    };
    assert!(db.mutate_agent_config(org, &lead(), &move_team).await?);
    assert_eq!(
        db.list_comms_participants(org, id).await?,
        [participant(id, agent())]
    );
    let remaining = db.list_comms_turns(org, id).await?;
    assert_eq!(remaining.len(), 2);
    for turn in remaining {
        let expected = if turn.target_agent_id == lead() {
            CommsTurnStatus::Cancelled
        } else {
            CommsTurnStatus::Queued
        };
        assert_eq!(turn.status, expected);
    }
    let closed = db.close_comms_room(org, id).await?.unwrap();
    assert!(closed.transitioned_to_closed);
    assert_eq!(closed.cancelled_queued_turns, 1);
    assert_eq!(closed.room.status, CommsRoomStatus::Closed);
    assert!(closed.room.closed_at.is_some());
    assert!(db.list_active_comms_turns().await?.is_empty());
    let again = db.close_comms_room(org, id).await?.unwrap();
    assert!(!again.transitioned_to_closed);
    assert_eq!(again.cancelled_queued_turns, 0);
    assert_eq!(again.room.closed_at, closed.room.closed_at);
    assert!(matches!(
        db.continue_comms_room(org, id, 1).await,
        Err(OwnerError::Conflict(_))
    ));
    assert!(matches!(
        db.add_comms_participant(&invited, true).await,
        Err(OwnerError::Conflict(_))
    ));
    Ok(())
}

async fn comms_turn_claims_have_one_winner(db: Store) -> Result<()> {
    use ClaimNextCommsTurnResult::{Claimed, Empty};

    let org = &org();
    db.warm_connections().await?;
    for round in 0..RACE_ROUNDS {
        // Leave enough budget for both claims and enqueue in ID order so both
        // backends agree on the winner even with equal creation timestamps.
        let id = &create_named_room(&db, &format!("room_{round}"), 0, 5, timestamp()).await?;
        db.add_comms_participant(&participant(id, lead()), false)
            .await?;
        let (msg, turns) = mentions(id, &format!("race_{round}"), &[agent(), lead()]);
        db.append_comms_message_and_enqueue_turns(&msg, &turns)
            .await?;

        let (left, right) = tokio::join!(
            db.claim_next_queued_comms_turn(org, id),
            db.claim_next_queued_comms_turn(org, id)
        );
        let (room, turn) = match (left?, right?) {
            (Claimed { room, turn }, Empty) | (Empty, Claimed { room, turn }) => (room, turn),
            other => panic!("expected one comms claim and one empty result, got {other:?}"),
        };
        assert_eq!(room.turn_count, 1);
        assert_eq!(turn.id, turns[0].id);
        assert_eq!(turn.status, CommsTurnStatus::Running);
        assert_eq!(
            db.list_active_comms_turns()
                .await?
                .iter()
                .map(|turn| (&turn.id, turn.status))
                .collect::<Vec<_>>(),
            [
                (&turns[0].id, CommsTurnStatus::Running),
                (&turns[1].id, CommsTurnStatus::Queued),
            ]
        );
        let closed = db.close_comms_room(org, id).await?.unwrap();
        assert_eq!(closed.room.turn_count, 1);
        assert_eq!(closed.cancelled_queued_turns, 1);
        db.complete_comms_turn(&CompleteCommsTurnInput {
            org_id: org.clone(),
            room_id: id.clone(),
            turn_id: turn.id,
            status: CommsTurnStatus::Completed,
            error_message: None,
        })
        .await?
        .unwrap();
    }
    assert!(db.list_active_comms_turns().await?.is_empty());
    Ok(())
}

async fn comms_mentions_and_turn_budget(db: Store) -> Result<()> {
    let org = &org();
    let id = &create_room(&db, 1).await?;
    db.add_comms_participant(&participant(id, lead()), false)
        .await?;
    let (msg, turns) = mentions(id, "build", &[lead(), agent()]);
    let posted = db
        .append_comms_message_and_enqueue_turns(&msg, &turns)
        .await?;
    assert!(!posted.already_existed);
    assert_eq!(posted.message.seq, 1);
    assert_eq!(posted.message.mentioned_agent_ids, msg.mentioned_agent_ids);
    assert_eq!(posted.enqueued_turns.len(), 2);
    assert_eq!(
        posted.enqueued_turns[0].created_at,
        posted.enqueued_turns[1].created_at
    );
    assert_eq!(posted.persisted_events.len(), 1);
    assert_eq!(posted.persisted_events[0].event_type, "message_posted");
    assert_eq!(
        posted.persisted_events[0].payload_json["message"]["id"],
        msg.id.as_str()
    );
    let retry = db
        .append_comms_message_and_enqueue_turns(&msg, &turns)
        .await?;
    assert!(retry.already_existed);
    assert_eq!(retry.message, posted.message);
    assert!(retry.enqueued_turns.is_empty() && retry.persisted_events.is_empty());

    let (follow_up, repeated) = mentions(id, "again", &[lead(), agent()]);
    let second = db
        .append_comms_message_and_enqueue_turns(&follow_up, &repeated)
        .await?;
    assert!(second.enqueued_turns.is_empty());
    assert_eq!(second.room.turn_count, 0);
    assert_eq!(second.message.seq, 2);
    assert_eq!(
        db.list_comms_messages(org, id).await?,
        [posted.message, second.message]
    );
    assert_eq!(db.list_comms_events(org, id, 0).await?.len(), 2);
    let queued = db.list_comms_turns(org, id).await?;
    // Active turns use the ID tie-breaker on both backends.
    assert_eq!(
        db.list_active_comms_turns()
            .await?
            .iter()
            .map(|turn| &turn.id)
            .collect::<Vec<_>>(),
        [&turns[1].id, &turns[0].id]
    );
    // Equal-time room listings and claims diverge. Memory retains insertion order
    // while PostgreSQL uses the turn ID to break ties.
    let expected = match &db.fixtures {
        Fixtures::Memory(_) => [&turns[0], &turns[1]],
        Fixtures::Postgres(_) => [&turns[1], &turns[0]],
    };
    assert_eq!(queued.len(), expected.len());
    for (saved, expected) in queued.iter().zip(expected) {
        assert_eq!(saved.id, expected.id);
        assert_eq!(saved.target_agent_id, expected.target_agent_id);
        assert_eq!(saved.triggered_by_message_id, msg.id);
        assert_eq!(saved.status, CommsTurnStatus::Queued);
    }

    for (count, expected_turn) in (1..=2).zip(expected) {
        let ClaimNextCommsTurnResult::Claimed { room, turn } =
            db.claim_next_queued_comms_turn(org, id).await?
        else {
            panic!("expected a queued mention");
        };
        assert_eq!(room.turn_count, count);
        assert_eq!(turn.status, CommsTurnStatus::Running);
        assert_eq!(turn.triggered_by_message_id, msg.id);
        assert!(matches!(
            db.claim_next_queued_comms_turn(org, id).await?,
            ClaimNextCommsTurnResult::Empty
        ));
        assert_eq!(turn.id, expected_turn.id);
        let finish = CompleteCommsTurnInput {
            org_id: org.clone(),
            room_id: id.clone(),
            turn_id: turn.id,
            status: CommsTurnStatus::Completed,
            error_message: None,
        };
        let completed = db.complete_comms_turn(&finish).await?.unwrap();
        assert_eq!(completed.status, CommsTurnStatus::Completed);
        assert_eq!(db.complete_comms_turn(&finish).await?, Some(completed));
        if count == 1 {
            let ClaimNextCommsTurnResult::TurnLimitReached { room } =
                db.claim_next_queued_comms_turn(org, id).await?
            else {
                panic!("expected the second queued mention to pause the room");
            };
            assert_eq!(room.status, CommsRoomStatus::Paused);
            assert_eq!((room.turn_count, room.turn_limit), (1, 1));
            let resumed = db.continue_comms_room(org, id, 2).await?.unwrap();
            assert_eq!((resumed.turn_count, resumed.turn_limit), (1, 3));
        }
    }
    assert!(matches!(
        db.claim_next_queued_comms_turn(org, id).await?,
        ClaimNextCommsTurnResult::Empty
    ));
    assert_eq!(db.get_comms_room(org, id).await?.unwrap().turn_count, 2);
    Ok(())
}

async fn comms_leases_and_event_replay(db: Store) -> Result<()> {
    let org = &org();
    let id = &create_room(&db, 5).await?;
    let (msg, turns) = mentions(id, "review", &[agent()]);
    let posted = db
        .append_comms_message_and_enqueue_turns(&msg, &turns)
        .await?;
    let turn_id = &turns[0].id;
    let grace = TimeDelta::seconds(10);
    assert!(!db.renew_comms_turn_lease(org, id, turn_id, grace).await?);
    let ClaimNextCommsTurnResult::Claimed { turn, .. } =
        db.claim_next_queued_comms_turn(org, id).await?
    else {
        panic!("expected a running turn");
    };
    assert_eq!(&turn.id, turn_id);
    assert!(turn.leased_until.is_none());
    let start = turn.started_at.unwrap();
    let expire = |at| {
        db.fail_stale_running_comms_turn_if_expired(org, id, turn_id, at, grace, "Lease expired")
    };
    let before_grace = start + grace - TimeDelta::microseconds(1);
    assert!(!expire(before_grace).await?);
    assert!(
        db.renew_comms_turn_lease(org, id, turn_id, grace / 2)
            .await?
    );
    assert!(
        !expire(before_grace).await?,
        "a short lease cannot shorten the initial grace period"
    );
    let first = TimeDelta::seconds(20);
    let longer = TimeDelta::seconds(30);
    for lease in [first, longer, first] {
        assert!(db.renew_comms_turn_lease(org, id, turn_id, lease).await?);
    }
    // Renewals are relative to the backend clock, not the claim time.
    let extended = db.list_comms_turns(org, id).await?[0].leased_until.unwrap();
    assert!(extended >= start + longer);

    let mut events = posted.persisted_events;
    for (seq, kind) in [(2, "turn_started"), (3, "delta_text"), (4, "tool_call")] {
        let event = db
            .append_comms_event(&AppendCommsEventInput {
                org_id: org.clone(),
                room_id: id.clone(),
                turn_id: Some(turn_id.clone()),
                event_type: kind.into(),
                payload_json: json!({"step": seq}),
            })
            .await?;
        assert_eq!(event.seq, seq);
        events.push(event);
    }
    assert_eq!(db.list_comms_events(org, id, 1).await?, events[1..]);
    assert_eq!(
        db.list_comms_events_filtered(org, id, 0, false, 2).await?,
        events[2..]
    );
    assert_eq!(
        db.list_comms_events_filtered(org, id, 1, true, 10).await?,
        events[1..]
    );
    // Only non-deltas are limited. Active deltas are merged in sequence order.
    assert_eq!(
        db.list_comms_events_filtered(org, id, 0, true, 2).await?,
        events[1..]
    );
    assert_eq!(
        db.list_comms_events_filtered(org, id, 0, true, 0).await?,
        events[2..3]
    );
    assert!(db.list_comms_events(&other_org(), id, 0).await?.is_empty());

    assert!(!expire(extended - TimeDelta::microseconds(1)).await?);
    if let Fixtures::Postgres(repos) = &db.fixtures {
        // PostgreSQL checks its own clock. Move both deadlines into the past.
        sqlx::query(
            "UPDATE agent_comms_turns SET started_at = $1, leased_until = $2
             WHERE org_id = $3 AND id = $4",
        )
        .bind(start - grace)
        .bind(start)
        .bind(org.as_str())
        .bind(turn_id.as_str())
        .execute(repos.pool())
        .await?;
    }
    assert!(expire(extended).await?);
    assert!(!expire(extended).await?);
    assert!(!db.renew_comms_turn_lease(org, id, turn_id, grace).await?);
    let failed = &db.list_comms_turns(org, id).await?[0];
    assert_eq!(failed.status, CommsTurnStatus::Failed);
    match &db.fixtures {
        Fixtures::Memory(_) => assert_eq!(failed.completed_at, Some(extended)),
        Fixtures::Postgres(_) => assert!(failed.completed_at.unwrap() >= start),
    }
    assert_eq!(failed.error_message.as_deref(), Some("Lease expired"));
    assert_eq!(
        db.list_comms_events_filtered(org, id, 1, true, 10).await?,
        [events[1].clone(), events[3].clone()]
    );
    assert_eq!(
        db.list_comms_events_filtered(org, id, 0, true, 2).await?,
        [events[1].clone(), events[3].clone()]
    );
    assert!(db.list_comms_events(org, id, 4).await?.is_empty());
    Ok(())
}

fn approval_card(policy: &ProductPolicy, name: &str) -> Result<DecisionCard> {
    Ok(DecisionCard::new(
        DecisionCardId::new(format!("card_{name}"))?,
        org(),
        policy.product_id.clone(),
        "Publish changes?",
        DecisionCardKind::PlanActionApproval {
            summary: "Open the release pull request".into(),
            action: ActionType::OpenPullRequest,
            target_environment: None,
            repository: Some(RepoIdentifier::parse("example/app")?),
        },
    )?)
}

fn accept() -> ResolveDecisionCardInput {
    ResolveDecisionCardInput {
        action: InboxResolutionAction::Accept,
        selected_option: None,
        note: Some("Approved".into()),
        terminal_outcome: None,
        operator_id: "reviewer".into(),
    }
}

async fn approval_resolution_has_one_winner(db: Store) -> Result<()> {
    let org = &org();
    let policy = create_product(&db, "app").await?;
    let room = create_room(&db, 5).await?;
    let (msg, turns) = mentions(&room, "approval", &[agent()]);
    db.append_comms_message_and_enqueue_turns(&msg, &turns)
        .await?;
    let turn = &turns[0].id;
    let metadata = json!({
        "comms_approval": true,
        "comms_room_id": room,
        "comms_turn_id": turn,
    });
    db.warm_connections().await?;
    for round in 0..RACE_ROUNDS {
        let card = approval_card(&policy, &format!("release_{round}"))?;
        db.create_decision_card_with_metadata(&card, &metadata)
            .await?;
        assert_eq!(
            db.list_pending_decision_cards(org).await?,
            std::slice::from_ref(&card)
        );
        let pending = db
            .list_pending_comms_approval_cards_for_turn(org, &room, turn)
            .await?;
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].card, card);
        assert_eq!(pending[0].inbox_metadata, metadata);
        assert!(
            db.list_pending_comms_approval_cards_for_turn(
                org,
                &room,
                &RoomTurnId::new("turn_other")?
            )
            .await?
            .is_empty()
        );
        assert!(
            db.list_pending_comms_approval_cards_for_turn(org, &RoomId::new("room_other")?, turn)
                .await?
                .is_empty()
        );
        assert!(
            db.list_pending_decision_cards(&other_org())
                .await?
                .is_empty()
        );

        race_approval(&db, &card).await?;
        assert!(db.list_pending_decision_cards(org).await?.is_empty());
        assert!(
            db.list_pending_comms_approval_cards_for_turn(org, &room, turn)
                .await?
                .is_empty()
        );
    }
    assert_eq!(
        db.list_decision_cards_for_org(org).await?.len(),
        RACE_ROUNDS
    );
    Ok(())
}

async fn race_approval(db: &Store, card: &DecisionCard) -> Result<()> {
    let org = &org();
    let accept = accept();
    let reject = ResolveDecisionCardInput {
        action: InboxResolutionAction::RequestChanges,
        note: Some("Revise the plan".into()),
        operator_id: "editor".into(),
        ..accept.clone()
    };
    assert!(matches!(
        db.resolve_decision_card_atomic(&other_org(), card.id(), &accept)
            .await,
        Err(OwnerError::NotFound(_))
    ));
    // A conditional terminal UPDATE can still yield one winner without a
    // row lock. Race two read-modify-write appends to expose lost updates.
    let ask = |note: &str| ResolveDecisionCardInput {
        action: InboxResolutionAction::AskQuestion,
        note: Some(note.into()),
        ..accept.clone()
    };
    let first = ask("Build ready?");
    let second = ask("Tests passed?");
    tokio::try_join!(
        db.resolve_decision_card_atomic(org, card.id(), &first),
        db.resolve_decision_card_atomic(org, card.id(), &second)
    )?;
    let pending = db.get_decision_card_record(org, card.id()).await?.unwrap();
    assert!(pending.card.is_pending());
    let mut questions: Vec<_> = pending.inbox_metadata["follow_up_questions"]
        .as_array()
        .unwrap()
        .iter()
        .map(|entry| entry["question"].as_str().unwrap())
        .collect();
    questions.sort_unstable();
    assert_eq!(questions, ["Build ready?", "Tests passed?"]);

    let results = tokio::join!(
        db.resolve_decision_card_atomic(org, card.id(), &accept),
        db.resolve_decision_card_atomic(org, card.id(), &reject)
    );
    let (winner, input) = match results {
        (Ok(outcome), Err(OwnerError::Conflict(_))) => (outcome, accept),
        (Err(OwnerError::Conflict(_)), Ok(outcome)) => (outcome, reject),
        other => panic!("expected one resolution and one conflict, got {other:?}"),
    };
    let saved = db.get_decision_card_record(org, card.id()).await?.unwrap();
    assert_eq!(saved.card, winner.record.card);
    assert_eq!(
        saved.inbox_metadata["follow_up_questions"],
        pending.inbox_metadata["follow_up_questions"]
    );
    assert!(saved.resolved_at.is_some() && !saved.card.is_pending());
    let resolution = saved.card.resolution().unwrap();
    assert_eq!(
        resolution.resolved_by,
        Some(DecisionActor::operator(&input.operator_id)?)
    );
    assert!(matches!(
        (input.action, &resolution.resolution),
        (
            InboxResolutionAction::Accept,
            DecisionResolution::Approved { .. }
        ) | (
            InboxResolutionAction::RequestChanges,
            DecisionResolution::Rejected { .. }
        )
    ));
    assert_eq!(
        saved.inbox_metadata["resolution_action"],
        json!(input.action)
    );
    assert_eq!(saved.inbox_metadata["resolution_note"], json!(input.note));
    Ok(())
}

async fn blocked_ticket(db: &Store, project: &ProjectRecord, name: &str) -> Result<TicketRecord> {
    let item = ticket(project, name);
    db.create_ticket(&item).await?;
    let block = TicketMutation {
        workflow: TicketWorkflowMutation::TransitionStage {
            target_stage: Some(TicketStage::Blocked),
            blocker: Some(ValidatedBlocker {
                reason: "Owner approval".into(),
                owner: "Lead".into(),
                next_action: "Resolve the card".into(),
            }),
            verified: false,
            pr_merged: false,
        },
        ..transition(None)
    };
    assert!(db.mutate_ticket(&org(), &item.id, &block).await?);
    Ok(db.get_ticket(&org(), &item.id).await?.unwrap())
}

async fn ticket_card(
    db: &Store,
    policy: &ProductPolicy,
    ticket: &TicketRecord,
    name: &str,
) -> Result<DecisionCard> {
    let card = approval_card(policy, name)?.with_context(
        Some(ticket.project_id.clone()),
        Some(ticket.id.clone()),
        None,
    )?;
    db.create_decision_card_with_metadata(&card, &json!({}))
        .await?;
    Ok(card)
}

async fn pending_card_order_and_rejection_holds(db: Store) -> Result<()> {
    let org = &org();
    let policy = create_product(&db, "app").await?;
    let project = create_project(&db, &policy, "main").await?;
    let ticket = blocked_ticket(&db, &project, "release").await?;
    let first = ticket_card(&db, &policy, &ticket, "zulu").await?;
    if matches!(db.fixtures, Fixtures::Memory(_)) {
        let record = db.get_decision_card_record(org, first.id()).await?.unwrap();
        wait_for_next_microsecond(record.created_at).await;
    }
    let second = ticket_card(&db, &policy, &ticket, "alpha").await?;
    // Known divergence: memory sorts pending cards by ID alone. PostgreSQL
    // sorts by creation time, using ID only to break ties.
    let expected = match &db.fixtures {
        Fixtures::Memory(_) => [&second, &first],
        Fixtures::Postgres(repos) => {
            set_postgres_order(
                repos,
                "UPDATE decision_cards SET created_at = $1 WHERE org_id = $2 AND id = $3",
                [first.id().as_str(), second.id().as_str()],
            )
            .await?;
            [&first, &second]
        }
    };
    assert_eq!(
        db.list_pending_decision_cards(org)
            .await?
            .iter()
            .collect::<Vec<_>>(),
        expected
    );

    let reject = ResolveDecisionCardInput {
        action: InboxResolutionAction::RequestChanges,
        note: Some("Revise plan".into()),
        ..accept()
    };
    let rejected = db
        .resolve_decision_card_atomic(org, first.id(), &reject)
        .await?;
    assert!(!rejected.ticket_unblocked);
    assert_eq!(
        db.list_pending_decision_cards(org).await?,
        std::slice::from_ref(&second)
    );
    let approved = db
        .resolve_decision_card_atomic(org, second.id(), &accept())
        .await?;
    assert!(db.list_pending_decision_cards(org).await?.is_empty());
    assert!(
        !approved.ticket_unblocked,
        "an earlier rejection must keep the ticket blocked"
    );
    assert_eq!(
        db.get_ticket(org, &ticket.id).await?.unwrap().workflow,
        ticket.workflow
    );
    Ok(())
}

fn pending_question(card: &DecisionCard, id: &str, asked_by: AgentId) -> PendingQuestionRecord {
    PendingQuestionRecord {
        id: id.into(),
        org_id: org(),
        product_id: card.product_id().clone(),
        project_id: card.project_id().cloned(),
        ticket_id: card.ticket_id().cloned(),
        execution_id: None,
        decision_card_id: Some(card.id().clone()),
        asked_by: Some(asked_by),
        question: "May we proceed?".into(),
        options: vec![],
        status: PendingQuestionStatus::Pending,
        answer: None,
        answered_by: None,
        answered_at: None,
        created_at: timestamp(),
        updated_at: timestamp(),
    }
}

async fn linked_questions_and_ticket_unblocking(db: Store) -> Result<()> {
    let org = &org();
    let policy = create_product(&db, "app").await?;
    let project = create_project(&db, &policy, "main").await?;
    let clean = blocked_ticket(&db, &project, "clean").await?;
    let guarded = blocked_ticket(&db, &project, "guarded").await?;
    let release = ticket_card(&db, &policy, &clean, "clean").await?;
    let review = ticket_card(&db, &policy, &guarded, "guarded").await?;

    let own = pending_question(&review, "question_beta", lead());
    let peer = pending_question(&review, "question_zulu", agent());
    let mut other = pending_question(&release, "question_alpha", agent());
    other.created_at += TimeDelta::seconds(1);
    other.updated_at = other.created_at;
    for question in [&peer, &other, &own] {
        db.seed_question(question.clone()).await?;
    }
    assert_eq!(
        db.list_pending_questions(org).await?,
        [own.clone(), peer.clone(), other.clone()]
    );
    let input = ResolveDecisionCardInput {
        operator_id: lead().as_str().to_ascii_uppercase(),
        ..accept()
    };
    let result = db
        .resolve_decision_card_atomic(org, review.id(), &input)
        .await?;
    assert_eq!(result.answered_questions, 1);
    assert!(!result.ticket_unblocked);
    assert_eq!(
        db.get_ticket(org, &guarded.id).await?.unwrap().workflow,
        guarded.workflow
    );
    assert_eq!(db.list_pending_questions(org).await?, [own.clone(), other]);
    let questions = db.list_questions_for_ticket(org, &guarded.id).await?;
    assert_eq!(questions.len(), 2);
    assert_eq!(questions[0], own, "self-answer guard is case insensitive");
    let answered = &questions[1];
    assert_eq!(answered.id, peer.id);
    assert_eq!(answered.status, PendingQuestionStatus::Answered);
    assert_eq!(answered.answer, input.note);
    assert_eq!(answered.answered_by.as_ref(), Some(&input.operator_id));
    assert!(answered.answered_at.is_some());

    let approved = db
        .resolve_decision_card_atomic(org, release.id(), &accept())
        .await?;
    assert_eq!(approved.answered_questions, 1);
    assert!(approved.ticket_unblocked);
    let restored = db.get_ticket(org, &clean.id).await?.unwrap();
    assert_eq!(restored.workflow.stage(), TicketStage::Ready);
    assert!(restored.workflow.blocker().is_none());
    assert_eq!(db.list_pending_questions(org).await?, [own]);
    Ok(())
}

async fn unknown_hold_reconciliation(db: Store) -> Result<()> {
    let org = &org();
    let policy = create_product(&db, "app").await?;
    let project = create_project(&db, &policy, "main").await?;
    let item = blocked_ticket(&db, &project, "release").await?;
    let run = execution(&item, ExecutionOutcome::UnknownHold)?;
    let card = DecisionCard::new(
        DecisionCardId::new("card_hold")?,
        org.clone(),
        policy.product_id,
        "Check execution",
        DecisionCardKind::EscalationHoldResolution {
            execution_id: Some(run.execution_id().clone()),
            reason: "Lost heartbeat".into(),
            is_unknown_outcome_hold: true,
        },
    )?
    .with_context(Some(project.id), Some(item.id.clone()), None)?;
    db.create_decision_card_with_metadata(&card, &json!({"context":"build"}))
        .await?;
    let reconcile = ResolveDecisionCardInput {
        terminal_outcome: Some(TerminalOutcome::Cancelled),
        note: Some("Confirmed cancellation".into()),
        ..accept()
    };
    // A missing execution must leave the linked rows untouched.
    assert!(matches!(
        db.resolve_decision_card_atomic(org, card.id(), &reconcile)
            .await,
        Err(OwnerError::Conflict(_))
    ));
    assert_eq!(
        db.list_pending_decision_cards(org).await?,
        std::slice::from_ref(&card)
    );
    assert_eq!(db.get_ticket(org, &item.id).await?.as_ref(), Some(&item));

    db.seed_execution(run.clone()).await?;
    let ask = ResolveDecisionCardInput {
        action: InboxResolutionAction::AskQuestion,
        note: Some("  Did it finish?  ".into()),
        ..accept()
    };
    let follow_up = db
        .resolve_decision_card_atomic(org, card.id(), &ask)
        .await?;
    assert!(!follow_up.ticket_unblocked);
    assert_eq!(follow_up.answered_questions, 0);
    let pending = db.get_decision_card_record(org, card.id()).await?.unwrap();
    assert_eq!(pending.card, card);
    assert!(pending.resolved_at.is_none());
    assert_eq!(pending.inbox_metadata["context"], "build");
    let questions = pending.inbox_metadata["follow_up_questions"]
        .as_array()
        .unwrap();
    assert_eq!(questions.len(), 1);
    assert_eq!(questions[0]["asked_by"], ask.operator_id);
    assert_eq!(questions[0]["question"], "Did it finish?");
    assert!(matches!(
        db.resolve_decision_card_atomic(org, card.id(), &accept())
            .await,
        Err(OwnerError::BadRequest(_))
    ));
    assert_eq!(
        db.get_decision_card_record(org, card.id()).await?,
        Some(pending)
    );
    assert_eq!(db.get_ticket(org, &item.id).await?.as_ref(), Some(&item));
    assert_eq!(
        db.list_active_execution_runs_for_org(org).await?[0].record,
        run
    );

    let settled = db
        .resolve_decision_card_atomic(org, card.id(), &reconcile)
        .await?;
    assert!(settled.ticket_unblocked);
    assert!(!settled.record.card.is_pending());
    assert_eq!(
        db.get_decision_card_record(org, card.id())
            .await?
            .unwrap()
            .card,
        settled.record.card
    );
    assert!(db.list_active_execution_runs_for_org(org).await?.is_empty());
    let runs = db.list_execution_runs_for_ticket(org, &item.id).await?;
    assert_eq!(runs.len(), 1);
    let finished = &runs[0];
    assert_eq!(finished.record.execution_id(), run.execution_id());
    assert_eq!(finished.record.outcome(), ExecutionOutcome::Cancelled);
    assert_eq!(
        finished.record.reconciliation_note(),
        reconcile.note.as_deref()
    );
    assert!(finished.finished_at.is_some());
    assert_eq!(
        db.get_ticket(org, &item.id)
            .await?
            .unwrap()
            .workflow
            .stage(),
        TicketStage::Ready
    );
    Ok(())
}

fn chat_question(session: &ChatSessionId, id: &str) -> CreateAgentQuestionRecord {
    CreateAgentQuestionRecord {
        source_kind: AgentQuestionSourceKind::Chat,
        chat_session_id: Some(session.clone()),
        ..question(id)
    }
}

fn question(id: &str) -> CreateAgentQuestionRecord {
    CreateAgentQuestionRecord {
        id: id.into(),
        org_id: org(),
        source_kind: AgentQuestionSourceKind::Comms,
        chat_session_id: None,
        comms_room_id: None,
        comms_room_title: None,
        turn_id: None,
        escalation_card_id: None,
        asked_by_agent_id: agent(),
        asked_by_agent_name: "Builder".into(),
        title: "Release".into(),
        context: None,
        questions: vec![AgentQuestionPrompt {
            id: "version".into(),
            header: None,
            prompt: "Which version?".into(),
            multi_select: false,
            allow_custom: true,
            options: vec![],
        }],
    }
}

fn room_question(room: &RoomId, id: &str) -> CreateAgentQuestionRecord {
    CreateAgentQuestionRecord {
        source_kind: AgentQuestionSourceKind::Comms,
        chat_session_id: None,
        comms_room_id: Some(room.clone()),
        comms_room_title: Some("Build review".into()),
        ..question(id)
    }
}

fn answers(version: &str) -> Vec<AgentQuestionAnswer> {
    vec![AgentQuestionAnswer {
        question_id: "version".into(),
        selected_option_ids: vec![],
        custom_text: Some(version.into()),
    }]
}

async fn questions_preserve_the_first_answer(db: Store) -> Result<()> {
    let org = &org();
    let session = db.create_chat_session(&chat("chat_questions")).await?;
    let request = chat_question(&session.id, "question_version");
    let mut created = db.create_agent_question(request.clone()).await?;
    assert_eq!(created.status, AgentQuestionStatus::Pending);
    assert!(matches!(
        db.create_agent_question(request).await,
        Err(OwnerError::Conflict(_))
    ));
    let room = create_room(&db, 5).await?;
    if matches!(db.fixtures, Fixtures::Memory(_)) {
        wait_for_next_microsecond(created.created_at).await;
    }
    let mut unrelated = db
        .create_agent_question(room_question(&room, "question_room"))
        .await?;
    if let Fixtures::Postgres(repos) = &db.fixtures {
        [created.created_at, unrelated.created_at] = set_postgres_order(
            repos,
            "UPDATE agent_questions SET created_at = $1 WHERE org_id = $2 AND id = $3",
            [&created.id, &unrelated.id],
        )
        .await?;
    }
    assert_eq!(
        db.list_pending_agent_questions_for_org(org).await?,
        [unrelated.clone(), created.clone()]
    );
    assert!(
        db.list_pending_agent_questions_for_org(&other_org())
            .await?
            .is_empty()
    );
    let read = db
        .mark_chat_session_read(org, &session.id, None)
        .await?
        .unwrap();
    assert_eq!(read.pending_question_count, 1);
    assert!(read.needs_attention);

    db.warm_connections().await?;
    let answered = race_answers(&db, &created.id).await?;
    assert_eq!(answered.status, AgentQuestionStatus::Answered);
    assert!(answered.answered_at.is_some());
    assert!(
        db.answer_agent_question_atomic(
            org,
            &created.id,
            vec![],
            Some("Retry".into()),
            "editor",
            None
        )
        .await?
        .is_none()
    );
    assert_eq!(
        db.list_agent_questions_for_chat(org, &session.id).await?,
        [answered]
    );
    assert_eq!(
        db.list_pending_agent_questions_for_org(org).await?,
        std::slice::from_ref(&unrelated)
    );
    let read = db
        .mark_chat_session_read(org, &session.id, None)
        .await?
        .unwrap();
    assert_eq!(read.pending_question_count, 0);
    assert!(!read.needs_attention);
    // Comms answers also lock the room before updating the question.
    for round in 0..RACE_ROUNDS {
        let question = db
            .create_agent_question(room_question(&room, &format!("question_{round}")))
            .await?;
        race_answers(&db, &question.id).await?;
    }
    let closed = db.close_comms_room(org, &room).await?.unwrap();
    assert_eq!(closed.dismissed_questions.len(), 1);
    assert_eq!(closed.dismissed_questions[0].id, unrelated.id);
    assert_eq!(
        closed.dismissed_questions[0].status,
        AgentQuestionStatus::Dismissed
    );
    assert!(
        db.list_pending_agent_questions_for_org(org)
            .await?
            .is_empty()
    );
    Ok(())
}

async fn race_answers(db: &Store, id: &str) -> Result<AgentQuestionItem> {
    let org = &org();
    let (first, second) = tokio::try_join!(
        db.answer_agent_question_atomic(
            org,
            id,
            answers("2.0"),
            Some("first".into()),
            "reviewer",
            None
        ),
        db.answer_agent_question_atomic(
            org,
            id,
            answers("3.0"),
            Some("second".into()),
            "editor",
            None
        )
    )?;
    let (winner, version, note) = match (first, second) {
        (Some(item), None) => (item, "2.0", "first"),
        (None, Some(item)) => (item, "3.0", "second"),
        other => panic!("expected exactly one answer, got {other:?}"),
    };
    assert_eq!(winner.answers, Some(answers(version)));
    assert_eq!(winner.answer_note.as_deref(), Some(note));
    assert_eq!(
        db.get_agent_question(org, id).await?.as_ref(),
        Some(&winner)
    );
    Ok(winner)
}

async fn question_compensation_and_dismissal(db: Store) -> Result<()> {
    let org = &org();
    let room = &create_room(&db, 5).await?;
    db.escalate_comms_room(&escalation(room, None)).await?;
    let q = db
        .create_agent_question(room_question(room, "question_delivery"))
        .await?;
    assert!(
        db.reopen_agent_question_after_delivery_error(org, &q.id)
            .await?
            .is_none()
    );
    let answered = db
        .answer_agent_question_atomic(
            org,
            &q.id,
            answers("2.0"),
            Some("Ship".into()),
            "reviewer",
            None,
        )
        .await?
        .unwrap();
    assert_eq!(answered.status, AgentQuestionStatus::Answered);
    assert!(
        db.dismiss_agent_question_atomic(org, &q.id, "reviewer", None)
            .await?
            .is_none()
    );
    let reopened = db
        .reopen_agent_question_after_delivery_error(org, &q.id)
        .await?
        .unwrap();
    assert_eq!(reopened.status, AgentQuestionStatus::Pending);
    assert!(
        reopened.answers.is_none()
            && reopened.answer_note.is_none()
            && reopened.answered_at.is_none()
    );
    assert_eq!(
        db.list_pending_agent_questions_for_org(org).await?,
        [reopened]
    );

    let (mut reply, turns) = mentions(room, "direct", &[agent()]);
    reply.resume_from_owner_input = true;
    reply.require_no_escalation_card = true;
    assert!(matches!(
        db.append_comms_message_and_enqueue_turns(&reply, &turns)
            .await,
        Err(OwnerError::Conflict(COMMS_ERR_ESCALATION_CARD_MISMATCH))
    ));
    let dismissed = db
        .dismiss_agent_question_atomic(org, &q.id, "reviewer", None)
        .await?
        .unwrap();
    assert_eq!(dismissed.status, AgentQuestionStatus::Dismissed);
    assert!(dismissed.answered_at.is_some());
    assert!(
        db.dismiss_agent_question_atomic(org, &q.id, "reviewer", None)
            .await?
            .is_none()
    );
    assert!(
        db.answer_agent_question_atomic(org, &q.id, answers("3.0"), None, "editor", None)
            .await?
            .is_none()
    );
    assert_eq!(db.get_agent_question(org, &q.id).await?, Some(dismissed));

    let delivered = db
        .append_comms_message_and_enqueue_turns(&reply, &turns)
        .await?;
    assert!(delivered.resumed_from_owner_input);
    assert_eq!(delivered.room.turn_limit, 5);
    assert_eq!(delivered.message.seq, 1);

    // A delivery failure racing room closure must never resurrect a question.
    let late = db
        .create_agent_question(room_question(room, "question_late"))
        .await?;
    db.answer_agent_question_atomic(org, &late.id, answers("2.0"), None, "reviewer", None)
        .await?
        .unwrap();
    db.close_comms_room(org, room).await?.unwrap();
    let closed = db
        .reopen_agent_question_after_delivery_error(org, &late.id)
        .await?
        .unwrap();
    assert_eq!(closed.status, AgentQuestionStatus::Dismissed);
    assert!(closed.answers.is_none() && closed.answered_at.is_some());
    assert!(matches!(
        db.answer_agent_question_atomic(org, &late.id, answers("3.0"), None, "editor", None)
            .await,
        Err(OwnerError::Conflict(COMMS_ERR_ROOM_CLOSED))
    ));
    assert!(
        db.list_pending_agent_questions_for_org(org)
            .await?
            .is_empty()
    );
    Ok(())
}

async fn linked_question_resolution_and_room_guards(db: Store) -> Result<()> {
    let org = &org();
    let policy = create_product(&db, "app").await?;
    let max = MAX_COMMS_ROOM_TURN_LIMIT;
    for (name, count, limit) in [("review", 0, 5), ("exhausted", max, max)] {
        let room =
            create_named_room(&db, &format!("room_{name}"), count, limit, timestamp()).await?;
        let card = approval_card(&policy, name)?;
        db.escalate_comms_room(&escalation(&room, Some(card.clone())))
            .await?;
        let question = db
            .create_agent_question(CreateAgentQuestionRecord {
                escalation_card_id: Some(card.id().clone()),
                ..room_question(&room, &format!("question_{name}"))
            })
            .await?;
        let id = &question.id;
        let mut link = LinkedEscalationCardResolution {
            card_id: card.id().clone(),
            input: accept(),
        };
        if limit == max {
            assert!(matches!(
                db.answer_agent_question_atomic(
                    org,
                    id,
                    answers("2.0"),
                    None,
                    "reviewer",
                    Some(&link)
                )
                .await,
                Err(OwnerError::Conflict(COMMS_ERR_MAX_TURN_LIMIT_REACHED))
            ));
        } else {
            // Invalid resolution must roll back the question update as well.
            link.input.terminal_outcome = Some(TerminalOutcome::Cancelled);
            assert!(matches!(
                db.answer_agent_question_atomic(
                    org,
                    id,
                    answers("2.0"),
                    None,
                    "reviewer",
                    Some(&link)
                )
                .await,
                Err(OwnerError::BadRequest(_))
            ));
            assert!(matches!(
                db.dismiss_agent_question_atomic(org, id, "reviewer", Some(&link))
                    .await,
                Err(OwnerError::BadRequest(_))
            ));
            link.input = accept();
        }
        assert_eq!(
            db.get_agent_question(org, id).await?.as_ref(),
            Some(&question)
        );
        assert_eq!(
            db.list_pending_decision_cards(org).await?,
            std::slice::from_ref(&card)
        );

        let settled = if limit == max {
            link.input.action = InboxResolutionAction::RequestChanges;
            link.input.note = Some("End discussion".into());
            let dismissed = db
                .dismiss_agent_question_atomic(org, id, "reviewer", Some(&link))
                .await?
                .unwrap();
            assert_eq!(dismissed.status, AgentQuestionStatus::Dismissed);
            dismissed
        } else {
            let answered = db
                .answer_agent_question_atomic(
                    org,
                    id,
                    answers("3.0"),
                    None,
                    "reviewer",
                    Some(&link),
                )
                .await?
                .unwrap();
            assert_eq!(answered.status, AgentQuestionStatus::Answered);
            assert_eq!(answered.answers, Some(answers("3.0")));
            assert!(
                db.reopen_agent_question_after_delivery_error(org, id)
                    .await?
                    .is_none()
            );
            answered
        };
        assert_eq!(db.get_agent_question(org, id).await?, Some(settled));
        let saved = db.get_decision_card_record(org, card.id()).await?.unwrap();
        assert!(saved.resolved_at.is_some() && !saved.card.is_pending());
        assert_eq!(
            saved.inbox_metadata["resolution_action"],
            json!(link.input.action)
        );
    }
    Ok(())
}

async fn host_pairing_has_one_winner(db: Store) -> Result<()> {
    let org = &org();
    db.warm_connections().await?;
    for round in 0..RACE_ROUNDS {
        let token = HostPairingTokenRecord {
            id: format!("pair_{round}"),
            org_id: org.clone(),
            token_hash: format!("{round:064x}"),
            label: None,
            expires_at: timestamp() + TimeDelta::minutes(10),
            consumed_at: None,
            consumed_host_id: None,
            created_at: timestamp(),
        };
        db.create_host_pairing_token(&token).await?;
        let attempt = |side: &str| ConsumeHostPairingInput {
            pairing_token_hash: token.token_hash.clone(),
            now: timestamp(),
            host_id: HostId::new(format!("host_{side}_{round}")).unwrap(),
            requested_name: Some(side.into()),
            host_token_hash: format!("{side}_{round}"),
            hostname: None,
            os: None,
            arch: None,
            daemon_version: None,
            installed_runtimes_json: json!({}),
        };
        let (a, b) = (attempt("first"), attempt("second"));
        let results = tokio::join!(
            db.consume_host_pairing_token_and_create_host(&a),
            db.consume_host_pairing_token_and_create_host(&b)
        );
        let (host, winner, loser) = match results {
            (Ok(host), Err(OwnerError::Unauthorized(_))) => (host, a, b),
            (Err(OwnerError::Unauthorized(_)), Ok(host)) => (host, b, a),
            other => panic!("expected one successful pairing, got {other:?}"),
        };
        assert_eq!(host.id, winner.host_id);
        assert_eq!(
            db.find_linked_host_by_token_hash(&winner.host_token_hash)
                .await?,
            Some(host)
        );
        assert!(db.get_linked_host(org, &loser.host_id).await?.is_none());
        assert!(
            db.find_linked_host_by_token_hash(&loser.host_token_hash)
                .await?
                .is_none()
        );
    }
    assert_eq!(db.list_linked_hosts(org).await?.len(), RACE_ROUNDS);
    Ok(())
}

async fn host_pairing_and_agent_binding(db: Store) -> Result<()> {
    let org = &org();
    let expires = timestamp() + TimeDelta::minutes(10);
    let token = HostPairingTokenRecord {
        id: "pair_build".into(),
        org_id: org.clone(),
        token_hash: "a".repeat(64),
        label: Some("Build machine".into()),
        expires_at: expires,
        consumed_at: None,
        consumed_host_id: None,
        created_at: timestamp(),
    };
    let expired = HostPairingTokenRecord {
        id: "pair_expired".into(),
        token_hash: "b".repeat(64),
        ..token.clone()
    };
    assert_eq!(db.create_host_pairing_token(&token).await?, token);
    db.create_host_pairing_token(&expired).await?;
    let id = &HostId::new("host_build")?;
    let mut pair = ConsumeHostPairingInput {
        pairing_token_hash: expired.token_hash,
        now: expires,
        host_id: id.clone(),
        requested_name: None,
        host_token_hash: "c".repeat(64),
        hostname: Some("build.example".into()),
        os: Some("linux".into()),
        arch: Some("x86_64".into()),
        daemon_version: None,
        installed_runtimes_json: json!({}),
    };
    assert!(matches!(
        db.consume_host_pairing_token_and_create_host(&pair).await,
        Err(OwnerError::Unauthorized(_))
    ));
    assert!(db.get_linked_host(org, id).await?.is_none());
    pair.pairing_token_hash = token.token_hash;
    pair.now = expires - TimeDelta::microseconds(1);
    let host = db.consume_host_pairing_token_and_create_host(&pair).await?;
    assert_eq!(host.name, "Build machine");
    assert_eq!(host.status, "active");
    assert_eq!(&host.org_id, org);
    assert_eq!(
        db.find_linked_host_by_token_hash(&pair.host_token_hash)
            .await?,
        Some(host)
    );
    let replay = ConsumeHostPairingInput {
        host_id: HostId::new("host_replay")?,
        host_token_hash: "d".repeat(64),
        ..pair.clone()
    };
    assert!(matches!(
        db.consume_host_pairing_token_and_create_host(&replay).await,
        Err(OwnerError::Unauthorized(_))
    ));
    assert!(db.get_linked_host(org, &replay.host_id).await?.is_none());
    assert!(db.get_linked_host(&other_org(), id).await?.is_none());
    assert!(!db.revoke_linked_host(&other_org(), id).await?);

    let presence = UpdateLinkedHostPresenceInput {
        host_id: id.clone(),
        hostname: None,
        os: None,
        arch: None,
        daemon_version: Some("1.0".into()),
        installed_runtimes_json: json!({"codex": true}),
        last_seen_at: expires + TimeDelta::minutes(1),
    };
    db.update_linked_host_presence(&presence).await?.unwrap();
    let edit = UpdateLinkedHostInput {
        org_id: org.clone(),
        host_id: id.clone(),
        name: Some("Build runner".into()),
        max_concurrent_runs: Some(Some(3)),
    };
    db.update_linked_host(&edit).await?.unwrap();
    let saved = db.get_linked_host(org, id).await?.unwrap();
    assert_eq!(saved.name, "Build runner");
    assert_eq!(saved.max_concurrent_runs, Some(3));
    assert_eq!(saved.hostname, pair.hostname);
    assert_eq!(
        saved.installed_runtimes_json,
        presence.installed_runtimes_json
    );
    assert_eq!(saved.last_seen_at, Some(presence.last_seen_at));
    let foreign_token = HostPairingTokenRecord {
        id: "pair_foreign".into(),
        org_id: other_org(),
        token_hash: "e".repeat(64),
        ..token
    };
    db.create_host_pairing_token(&foreign_token).await?;
    let foreign = db
        .consume_host_pairing_token_and_create_host(&ConsumeHostPairingInput {
            pairing_token_hash: foreign_token.token_hash,
            host_id: HostId::new("host_foreign")?,
            host_token_hash: "f".repeat(64),
            ..pair
        })
        .await?;
    assert_eq!(db.list_linked_hosts(org).await?, [saved]);
    assert_eq!(db.list_linked_hosts(&other_org()).await?, [foreign]);

    let bind = AgentConfigMutation {
        host_id: Some(Some(id.clone())),
        ..Default::default()
    };
    assert!(db.mutate_agent_config(org, &agent(), &bind).await?);
    assert_eq!(
        db.get_agent(org, &agent()).await?.unwrap().host_id(),
        Some(id)
    );
    assert!(matches!(
        db.revoke_linked_host(org, id).await,
        Err(OwnerError::Conflict(_))
    ));
    let unbind = AgentConfigMutation {
        host_id: Some(None),
        ..Default::default()
    };
    assert!(db.mutate_agent_config(org, &agent(), &unbind).await?);
    assert!(db.revoke_linked_host(org, id).await?);
    assert!(!db.revoke_linked_host(org, id).await?);
    assert!(db.list_linked_hosts(org).await?.is_empty());
    assert_eq!(
        db.get_linked_host(org, id).await?.unwrap().status,
        "revoked"
    );
    assert!(db.update_linked_host_presence(&presence).await?.is_none());
    assert!(db.update_linked_host(&edit).await?.is_none());
    assert!(matches!(
        db.mutate_agent_config(org, &agent(), &bind).await,
        Err(OwnerError::BadRequest(_))
    ));
    Ok(())
}
