//! Each contract runs against a fresh memory store and, when configured, a migrated
//! PostgreSQL schema. CI requires TEST_DATABASE_URL with REQUIRE_POSTGRES_TESTS=1.
//! Local runs also accept DATABASE_URL pointing to a disposable test database.

use std::panic::AssertUnwindSafe;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use chrono::{DateTime, TimeDelta, Utc};
use dispatch_core::{
    ActionType, Agent, AgentId, ChatMessageId, ChatMessageRole, ChatMessageStatus, ChatScopeKind,
    ChatSessionId, ChatSessionStatus, ChatTurnId, ChatTurnMode, ChatTurnStatus,
    CommsMessageSenderKind, CommsRoomKind, CommsRoomStatus, CommsTurnStatus, DecisionActor,
    DecisionCard, DecisionCardId, DecisionCardKind, DecisionResolution, EnvironmentTier,
    ExecutionGuardrails, HostId, OrgId, Organization, PolicyScope, Product, ProductId,
    ProductPolicy, ProductStatus, ProjectGuardrails, ProjectId, ProjectScope, ProjectUsage,
    RepoIdentifier, RoomId, RoomMessageId, RoomTurnId, RuntimeKind, ServerConfig,
    TargetEnvironment, Team, TeamId, TicketId, TicketStage, TicketWorkflow,
};
use dispatch_server::db::{
    ProjectRecord, ProjectStatus, Repositories, TicketRecord, run_migrations,
};
use dispatch_server::owner::backend::{
    AgentConfigMutation, AppendChatEventInput, AppendChatMessageInput, AppendCommsEventInput,
    AppendCommsMessageInput, ChatSessionMutation, ClaimNextCommsTurnResult, CommsParticipantRecord,
    CommsRoomEventSeed, CommsRoomRecord, CompleteChatTurnInput, CompleteCommsTurnInput,
    ConsumeHostPairingInput, CreateAgentQuestionRecord, EnqueueChatTurnInput,
    EnqueueCommsTurnInput, HostPairingTokenRecord, NewChatSessionInput, NewCommsRoomInput,
    ProductMutation, ResolveDecisionCardInput, TeamMutation, TicketMutation,
    TicketWorkflowMutation, UpdateLinkedHostInput, UpdateLinkedHostPresenceInput, ValidatedBlocker,
};
use dispatch_server::owner::{
    AgentQuestionAnswer, AgentQuestionPrompt, AgentQuestionSourceKind, AgentQuestionStatus,
    InMemoryOwnerBackend, InboxResolutionAction, OwnerBackend, OwnerError, OwnerService,
    PostgresOwnerBackend, TicketListQuery,
};
use futures_util::FutureExt;
use serde_json::json;
use sqlx::postgres::PgPoolOptions;

type Store = Arc<dyn OwnerBackend>;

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
    let memory = InMemoryOwnerBackend::new();
    for organization in organizations() {
        memory.seed_organization(organization).await?;
    }
    for team in teams() {
        memory.seed_team(team).await?;
    }
    let db: Store = Arc::new(memory);
    seed_agents(&db).await?;
    contract(db).await
}

fn test_database_url() -> Option<String> {
    let url = |key| {
        std::env::var(key)
            .ok()
            .map(|s| s.trim().to_owned())
            .filter(|s| !s.is_empty())
    };
    if let Some(test_url) = url("TEST_DATABASE_URL") {
        return Some(test_url);
    }
    assert!(
        std::env::var("REQUIRE_POSTGRES_TESTS").as_deref() != Ok("1"),
        "REQUIRE_POSTGRES_TESTS=1 is set, but TEST_DATABASE_URL is missing or empty"
    );
    url("DATABASE_URL")
}

async fn run_postgres(contract: impl AsyncFnOnce(Store) -> Result<()>) -> Result<()> {
    let Some(url) = test_database_url() else {
        eprintln!("Skipping PostgreSQL contract without TEST_DATABASE_URL or DATABASE_URL");
        return Ok(());
    };
    let schema = format!("dispatch_parity_{:016x}", rand::random::<u64>());
    let admin = PgPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(10))
        .connect(&url)
        .await?;
    sqlx::query(&format!(r#"CREATE SCHEMA "{schema}""#))
        .execute(&admin)
        .await?;
    let search_path = format!(r#"SET search_path TO "{schema}""#);
    let pool = PgPoolOptions::new()
        .max_connections(6)
        .acquire_timeout(Duration::from_secs(10))
        .after_connect(move |conn, _| {
            let stmt = search_path.clone();
            Box::pin(async move {
                sqlx::query(&stmt).execute(conn).await?;
                Ok(())
            })
        })
        .connect_lazy(&url)?;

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
        let db: Store = Arc::new(PostgresOwnerBackend::new(repos));
        seed_agents(&db).await?;
        contract(db).await
    })
    .catch_unwind()
    .await;
    pool.close().await;
    sqlx::query(&format!(r#"DROP SCHEMA "{schema}" CASCADE"#))
        .execute(&admin)
        .await?;
    admin.close().await;
    outcome.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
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
    chat_workspace_and_session_lifecycle,
    chat_turn_claims_and_interruptions,
    chat_replay_and_read_watermarks,
    comms_membership_and_room_lifecycle,
    comms_mentions_and_turn_budget,
    comms_leases_and_event_replay,
    approval_resolution_has_one_winner,
    questions_preserve_the_first_answer,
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
    assert_eq!(roster.len(), 2);
    assert_eq!(
        roster
            .iter()
            .find(|a| a.id() == &agent())
            .unwrap()
            .reports_to(),
        Some(&lead())
    );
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
    let third = ticket(&cli, "third");
    for item in [&first, &second, &third] {
        db.create_ticket(item).await?;
    }
    assert!(matches!(
        db.create_ticket(&first).await,
        Err(OwnerError::Conflict(_))
    ));
    assert_eq!(db.list_tickets_for_org(org).await?.len(), 3);
    assert!(db.list_tickets_for_org(&other_org()).await?.is_empty());
    assert!(db.get_ticket(&other_org(), &first.id).await?.is_none());

    // The backend lists by organization. The owner service applies the two finer filters.
    let service = OwnerService::new(
        db.clone(),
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
        let mut ids: Vec<_> = result.tickets.into_iter().map(|t| t.id).collect();
        ids.sort();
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
    let org = &org();
    let policy = create_product(&db, "app").await?;
    let project = create_project(&db, &policy, "main").await?;
    let item = ticket(&project, "release");
    db.create_ticket(&item).await?;
    let id = &item.id;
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
    let sessions = db.list_chat_sessions_for_org(org).await?;
    assert_eq!(sessions.len(), 1);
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
    let (_, completed, inserted) = db.complete_chat_turn(&finish).await?;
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

    let cancelled = db
        .cancel_queued_chat_turn(org, id, &second.turn_id, "Stop")
        .await?
        .unwrap();
    assert_eq!(cancelled.status, ChatTurnStatus::Interrupted);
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
    assert_eq!(interrupted.interrupted[0].id, third.turn_id);
    assert_eq!(
        interrupted.interrupted[0].status,
        ChatTurnStatus::Interrupted
    );
    assert!(interrupted.interrupted_reason.is_some());
    assert!(
        db.claim_next_queued_chat_turn(org, id)
            .await?
            .interrupted
            .is_empty()
    );
    assert!(db.list_active_chat_turns().await?.is_empty());
    let turns = db.list_chat_turns_for_session(org, id).await?;
    assert_eq!(
        turns,
        [completed, cancelled, interrupted.interrupted[0].clone()]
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
    db.complete_chat_turn(&completion(&turn)).await?;
    let (history, high) = db.list_chat_events_since_filtered(org, id, 1, true).await?;
    assert_eq!(history, events[2..3]);
    assert_eq!(
        high, 4,
        "the cursor must advance past hidden trailing deltas"
    );
    assert!(db.list_chat_events_since(org, id, high).await?.is_empty());
    assert_eq!(
        db.list_chat_events_since_filtered(org, id, 0, false)
            .await?,
        (events, 4)
    );

    for (requested, expected) in [(Some(2), 2), (Some(1), 2), (Some(99), 4), (None, 4)] {
        let read = db
            .mark_chat_session_read(org, id, requested)
            .await?
            .unwrap();
        assert_eq!((read.latest_event_seq, read.last_read_seq), (4, expected));
        assert_eq!(read.needs_attention, expected < 4);
    }
    // A read past the tail must not silently acknowledge the next event.
    let mut next = AppendChatEventInput {
        org_id: org.clone(),
        session_id: id.clone(),
        turn_id: Some(ChatTurnId::new("turn_missing")?),
        event_type: "turn_completed".into(),
        payload_json: json!({}),
        mark_needs_attention: true,
    };
    assert!(matches!(
        db.append_chat_event(&next).await,
        Err(OwnerError::NotFound(_))
    ));
    next.turn_id = Some(turn.turn_id);
    assert_eq!(db.append_chat_event(&next).await?.seq, 5);
    let unread = db.get_chat_session(org, id).await?.unwrap();
    assert_eq!((unread.latest_event_seq, unread.last_read_seq), (5, 4));
    assert!(unread.needs_attention);
    let read = db.mark_chat_session_read(org, id, None).await?.unwrap();
    assert_eq!(read.last_read_seq, 5);
    assert!(!read.needs_attention);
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
    let id = RoomId::new("room_build")?;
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
            turn_count: 0,
            turn_limit,
            escalation_card_id: None,
            created_at: timestamp(),
            updated_at: timestamp(),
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
    assert_eq!(queued.len(), 2);
    for expected in &turns {
        let saved = queued.iter().find(|t| t.id == expected.id).unwrap();
        assert_eq!(saved.target_agent_id, expected.target_agent_id);
        assert_eq!(saved.triggered_by_message_id, msg.id);
        assert_eq!(saved.status, CommsTurnStatus::Queued);
    }

    // TODO: Align equal-time claims. Memory uses insertion order, PostgreSQL uses turn ID.
    let mut claimed = Vec::new();
    for count in 1..=2 {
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
        claimed.push(turn.id.clone());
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
    let mut expected: Vec<_> = turns.into_iter().map(|t| t.id).collect();
    expected.sort();
    claimed.sort();
    assert_eq!(claimed, expected);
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
    assert!(
        !db.renew_comms_turn_lease(org, id, turn_id, timestamp())
            .await?
    );
    let ClaimNextCommsTurnResult::Claimed { turn, .. } =
        db.claim_next_queued_comms_turn(org, id).await?
    else {
        panic!("expected a running turn");
    };
    assert_eq!(&turn.id, turn_id);
    assert!(turn.leased_until.is_none());
    let start = turn.started_at.unwrap();
    let grace = TimeDelta::seconds(10);
    let expire = |at| {
        db.fail_stale_running_comms_turn_if_expired(org, id, turn_id, at, grace, "Lease expired")
    };
    let before_grace = start + grace - TimeDelta::microseconds(1);
    assert!(!expire(before_grace).await?);
    assert!(
        db.renew_comms_turn_lease(org, id, turn_id, before_grace)
            .await?
    );
    assert!(
        !expire(before_grace).await?,
        "a short lease cannot shorten the initial grace period"
    );
    let first = start + TimeDelta::seconds(20);
    let extended = first + TimeDelta::seconds(10);
    for until in [first, extended, first] {
        assert!(db.renew_comms_turn_lease(org, id, turn_id, until).await?);
    }
    assert_eq!(
        db.list_comms_turns(org, id).await?[0].leased_until,
        Some(extended)
    );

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
    assert!(db.list_comms_events(&other_org(), id, 0).await?.is_empty());

    assert!(!expire(extended - TimeDelta::microseconds(1)).await?);
    assert!(expire(extended).await?);
    assert!(!expire(extended).await?);
    assert!(
        !db.renew_comms_turn_lease(org, id, turn_id, extended + grace)
            .await?
    );
    let failed = &db.list_comms_turns(org, id).await?[0];
    assert_eq!(failed.status, CommsTurnStatus::Failed);
    assert_eq!(failed.completed_at, Some(extended));
    assert_eq!(failed.error_message.as_deref(), Some("Lease expired"));
    assert_eq!(
        db.list_comms_events_filtered(org, id, 1, true, 10).await?,
        [events[1].clone(), events[3].clone()]
    );
    assert!(db.list_comms_events(org, id, 4).await?.is_empty());
    Ok(())
}

async fn approval_resolution_has_one_winner(db: Store) -> Result<()> {
    let org = &org();
    let policy = create_product(&db, "app").await?;
    let room = create_room(&db, 5).await?;
    let (msg, turns) = mentions(&room, "approval", &[agent()]);
    db.append_comms_message_and_enqueue_turns(&msg, &turns)
        .await?;
    let turn = &turns[0].id;
    let card = DecisionCard::new(
        DecisionCardId::new("card_release")?,
        org.clone(),
        policy.product_id,
        "Publish changes?",
        DecisionCardKind::PlanActionApproval {
            summary: "Open the release pull request".into(),
            action: ActionType::OpenPullRequest,
            target_environment: None,
            repository: Some(RepoIdentifier::parse("example/app")?),
        },
    )?;
    let metadata = json!({
        "comms_approval": true,
        "comms_room_id": room,
        "comms_turn_id": turn,
    });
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
        db.list_pending_comms_approval_cards_for_turn(org, &room, &RoomTurnId::new("turn_other")?)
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

    let accept = ResolveDecisionCardInput {
        action: InboxResolutionAction::Accept,
        selected_option: None,
        note: Some("Approved".into()),
        terminal_outcome: None,
        operator_id: "reviewer".into(),
    };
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
    assert_eq!(db.list_decision_cards_for_org(org).await?, [saved]);
    assert!(db.list_pending_decision_cards(org).await?.is_empty());
    assert!(
        db.list_pending_comms_approval_cards_for_turn(org, &room, turn)
            .await?
            .is_empty()
    );
    Ok(())
}

async fn questions_preserve_the_first_answer(db: Store) -> Result<()> {
    let org = &org();
    let session = db.create_chat_session(&chat("chat_questions")).await?;
    let request = CreateAgentQuestionRecord {
        id: "question_version".into(),
        org_id: org.clone(),
        source_kind: AgentQuestionSourceKind::Chat,
        chat_session_id: Some(session.id.clone()),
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
    };
    let created = db.create_agent_question(request.clone()).await?;
    assert_eq!(created.status, AgentQuestionStatus::Pending);
    assert!(matches!(
        db.create_agent_question(request.clone()).await,
        Err(OwnerError::Conflict(_))
    ));
    let room = create_room(&db, 5).await?;
    let unrelated = db
        .create_agent_question(CreateAgentQuestionRecord {
            id: "question_room".into(),
            source_kind: AgentQuestionSourceKind::Comms,
            chat_session_id: None,
            comms_room_id: Some(room.clone()),
            comms_room_title: Some("Build review".into()),
            ..request
        })
        .await?;
    assert_eq!(db.list_pending_agent_questions_for_org(org).await?.len(), 2);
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

    let answers = vec![AgentQuestionAnswer {
        question_id: "version".into(),
        selected_option_ids: vec![],
        custom_text: Some("2.0".into()),
    }];
    let answered = db
        .answer_agent_question_atomic(org, &created.id, answers.clone(), None, "reviewer", None)
        .await?
        .unwrap();
    assert_eq!(answered.status, AgentQuestionStatus::Answered);
    assert_eq!(answered.answers, Some(answers));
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
    assert!(db.list_linked_hosts(org).await?.contains(&saved));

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
