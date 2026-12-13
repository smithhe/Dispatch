//! End-to-end integration tests for authenticated owner workspace HTTP endpoints:
//! `/api/v1/dashboard`, `/api/v1/tickets`, `/api/v1/tickets/{ticket_id}`,
//! `/api/v1/tickets/{ticket_id}/stage`, `/api/v1/tickets/{ticket_id}/stop`,
//! `/api/v1/search`, and `/api/v1/saved-views`.

use std::collections::HashMap;
use std::sync::Arc;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode, header};
use chrono::{Duration as ChronoDuration, Utc};
use dispatch_core::{
    ActionType, Agent, AgentId, AgentStatus, DecisionCard, DecisionCardId, DecisionCardKind,
    EnvironmentTier, ExecutionGuardrails, ExecutionId, ExecutionOutcome, ExecutionRecord,
    GitCommitSha, GoalGuardrails, GoalId, GoalUsage, OrgId, Organization, PolicyScope, ProjectId,
    ProjectPolicy, PullRequestRef, RepoIdentifier, ReviewGate, ReviewId, ReviewPolicy,
    ReviewRecord, ReviewVerdict, RuntimeKind, ServerConfig, TargetEnvironment, Team, TeamId,
    TicketId, TicketKind, TicketStage, TicketWorkflow,
};
use dispatch_server::auth::crypto::{
    NATIVE_OWNER_TOKEN_PREFIX, WEB_SESSION_TOKEN_PREFIX, hash_csrf_token, hash_native_owner_token,
    hash_web_session_token,
};
use dispatch_server::auth::{
    AuthPolicy, AuthService, CSRF_HEADER_NAME, InMemorySessionStore, InMemoryWorkerTokenStore,
    OwnerSession, SESSION_COOKIE_NAME, SessionKind, SessionStore, system_clock,
};
use dispatch_server::db::{
    ExecutionRunRecord, GoalRecord, GoalStatus, PendingQuestionRecord, PendingQuestionStatus,
    TicketRecord,
};
use dispatch_server::owner::InMemoryOwnerBackend;
use dispatch_server::{AppState, build_router};
use serde_json::{Value, json};
use tower::ServiceExt;

const WEB_ORIGIN: &str = "http://localhost:5173";

struct OwnerHarness {
    app: Router,
    backend: Arc<InMemoryOwnerBackend>,
    org_a: OrgId,
    org_b: OrgId,
    project_a: ProjectId,
    goal_a: GoalId,
    ticket_code: TicketId,
    ticket_blocked: TicketId,
    ticket_non_code: TicketId,
    ticket_org_b: TicketId,
    agent_codex: AgentId,
    agent_cursor: AgentId,
    agent_antigravity: AgentId,
    owner_bearer: String,
    web_cookie: String,
    csrf_token: String,
    worker_bearer: String,
}

async fn setup_harness() -> OwnerHarness {
    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env.insert("DISPATCH_WEB_ORIGIN".into(), WEB_ORIGIN.into());
    let config = Arc::new(ServerConfig::from_map(&env).expect("valid config"));

    let session_store = Arc::new(InMemorySessionStore::new());
    let worker_store = Arc::new(InMemoryWorkerTokenStore::new());
    let now = Utc::now();

    let owner_bearer = format!("{NATIVE_OWNER_TOKEN_PREFIX}test_native_owner_token_001");
    session_store
        .create(OwnerSession::new(
            "sess_native_1".into(),
            hash_native_owner_token(&owner_bearer),
            SessionKind::NativeBearer,
            "owner-subject-1".into(),
            Some("owner@example.com".into()),
            Some("Workspace Owner".into()),
            None,
            now,
            now + ChronoDuration::hours(8),
        ))
        .await
        .expect("insert native owner session");

    let web_cookie = format!("{WEB_SESSION_TOKEN_PREFIX}test_web_cookie_001");
    let csrf_token = "csrf_token_secret_001".to_string();
    session_store
        .create(OwnerSession::new(
            "sess_web_1".into(),
            hash_web_session_token(&web_cookie),
            SessionKind::WebCookie,
            "owner-subject-1".into(),
            Some("owner@example.com".into()),
            Some("Workspace Owner".into()),
            Some(hash_csrf_token(&csrf_token)),
            now,
            now + ChronoDuration::hours(8),
        ))
        .await
        .expect("insert web owner session");

    let auth = AuthService::new(
        Arc::clone(&config),
        session_store,
        worker_store,
        AuthPolicy::default(),
        system_clock(),
    );

    let backend = Arc::new(InMemoryOwnerBackend::new());
    let org_a = OrgId::new("org_alpha").unwrap();
    let org_b = OrgId::new("org_beta").unwrap();
    let team_a = TeamId::new("team_core").unwrap();
    let team_b = TeamId::new("team_beta").unwrap();
    let project_a = ProjectId::new("proj_dispatch").unwrap();
    let project_b = ProjectId::new("proj_beta").unwrap();
    let goal_a = GoalId::new("goal_alpha_1").unwrap();
    let goal_b = GoalId::new("goal_beta_1").unwrap();

    backend
        .seed_organization(Organization::new(org_a.clone(), "Alpha Org", "alpha-org").unwrap())
        .await
        .unwrap();
    backend
        .seed_organization(Organization::new(org_b.clone(), "Beta Org", "beta-org").unwrap())
        .await
        .unwrap();
    backend
        .seed_team(Team::new(team_a.clone(), org_a.clone(), "Core", "CORE").unwrap())
        .await
        .unwrap();
    backend
        .seed_team(Team::new(team_b.clone(), org_b.clone(), "Beta", "BETA").unwrap())
        .await
        .unwrap();

    let agent_codex = AgentId::new("agent_codex").unwrap();
    let agent_cursor = AgentId::new("agent_cursor").unwrap();
    let agent_antigravity = AgentId::new("agent_antigravity").unwrap();

    backend
        .seed_agent(
            Agent::new(
                agent_codex.clone(),
                org_a.clone(),
                team_a.clone(),
                "Codex Builder",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    backend
        .seed_agent(
            Agent::new(
                agent_cursor.clone(),
                org_a.clone(),
                team_a.clone(),
                "Cursor Cloud Reviewer",
                "reviewer",
                RuntimeKind::CursorCloud,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    backend
        .seed_agent(
            Agent::new(
                agent_antigravity.clone(),
                org_a.clone(),
                team_a.clone(),
                "Antigravity Planner",
                "architect",
                RuntimeKind::Antigravity,
            )
            .unwrap()
            .with_status(AgentStatus::Paused),
        )
        .await
        .unwrap();

    let scope_a = PolicyScope::new(
        [RepoIdentifier::parse("acme/dispatch").unwrap()],
        [TargetEnvironment::new("staging", EnvironmentTier::Staging).unwrap()],
        [ActionType::ReadRepo, ActionType::OpenPullRequest],
    )
    .unwrap();
    backend
        .seed_project_policy(ProjectPolicy {
            org_id: org_a.clone(),
            project_id: project_a.clone(),
            scope: scope_a.clone(),
            execution_guardrails: ExecutionGuardrails::default(),
            goal_guardrails: GoalGuardrails::default(),
        })
        .await;
    backend
        .seed_project_policy(ProjectPolicy {
            org_id: org_b.clone(),
            project_id: project_b.clone(),
            scope: scope_a,
            execution_guardrails: ExecutionGuardrails::default(),
            goal_guardrails: GoalGuardrails::default(),
        })
        .await;

    backend
        .seed_goal(GoalRecord {
            id: goal_a.clone(),
            org_id: org_a.clone(),
            project_id: project_a.clone(),
            title: "Ship Kanban Board".into(),
            description: "Deliver Atlas-inspired workspace".into(),
            status: GoalStatus::Active,
            usage: GoalUsage {
                active_secs: 3600,
                attempts: 4,
                review_rounds: 1,
            },
            created_at: now,
            updated_at: now,
        })
        .await;
    backend
        .seed_goal(GoalRecord {
            id: goal_b.clone(),
            org_id: org_b.clone(),
            project_id: project_b.clone(),
            title: "Beta Private Goal".into(),
            description: "Isolated tenant goal".into(),
            status: GoalStatus::Active,
            usage: GoalUsage::default(),
            created_at: now,
            updated_at: now,
        })
        .await;

    let ticket_code = TicketId::new("tkt_code_1").unwrap();
    let ticket_blocked = TicketId::new("tkt_blocked_1").unwrap();
    let ticket_non_code = TicketId::new("tkt_non_code_1").unwrap();
    let ticket_child = TicketId::new("tkt_child_1").unwrap();
    let ticket_org_b = TicketId::new("tkt_beta_1").unwrap();

    backend
        .seed_ticket(TicketRecord {
            id: ticket_code.clone(),
            org_id: org_a.clone(),
            project_id: project_a.clone(),
            goal_id: goal_a.clone(),
            parent_ticket_id: None,
            assigned_agent_id: Some(agent_codex.clone()),
            linear_issue_id: None,
            title: "Build owner workspace API".into(),
            description: "Expose dashboard and board endpoints".into(),
            workflow: TicketWorkflow::new(TicketStage::InProgress).unwrap(),
            created_at: now,
            updated_at: now,
        })
        .await;

    let mut blocked_wf = TicketWorkflow::new(TicketStage::Ready).unwrap();
    blocked_wf
        .block(
            "Awaiting OIDC redirect approval",
            "owner",
            "Approve decision card in Inbox",
        )
        .unwrap();
    backend
        .seed_ticket(TicketRecord {
            id: ticket_blocked.clone(),
            org_id: org_a.clone(),
            project_id: project_a.clone(),
            goal_id: goal_a.clone(),
            parent_ticket_id: None,
            assigned_agent_id: Some(agent_cursor.clone()),
            linear_issue_id: None,
            title: "Wire OIDC callback redirect".into(),
            description: "Validate strict origin list".into(),
            workflow: blocked_wf,
            created_at: now,
            updated_at: now,
        })
        .await;

    backend
        .seed_ticket(TicketRecord {
            id: ticket_non_code.clone(),
            org_id: org_a.clone(),
            project_id: project_a.clone(),
            goal_id: goal_a.clone(),
            parent_ticket_id: None,
            assigned_agent_id: None,
            linear_issue_id: None,
            title: "Draft rollout checklist".into(),
            description: "Non-code operational runbook".into(),
            workflow: TicketWorkflow::new_with_kind(TicketStage::InProgress, TicketKind::NonCode)
                .unwrap(),
            created_at: now,
            updated_at: now,
        })
        .await;

    backend
        .seed_ticket(TicketRecord {
            id: ticket_child.clone(),
            org_id: org_a.clone(),
            project_id: project_a.clone(),
            goal_id: goal_a.clone(),
            parent_ticket_id: Some(ticket_code.clone()),
            assigned_agent_id: None,
            linear_issue_id: None,
            title: "Add saved views migration".into(),
            description: "Create 0007_saved_views.sql".into(),
            workflow: TicketWorkflow::new(TicketStage::Backlog).unwrap(),
            created_at: now,
            updated_at: now,
        })
        .await;

    backend
        .seed_ticket(TicketRecord {
            id: ticket_org_b.clone(),
            org_id: org_b.clone(),
            project_id: project_b.clone(),
            goal_id: goal_b.clone(),
            parent_ticket_id: None,
            assigned_agent_id: None,
            linear_issue_id: None,
            title: "Confidential Beta Ticket".into(),
            description: "Must never leak to org_alpha".into(),
            workflow: TicketWorkflow::new(TicketStage::Ready).unwrap(),
            created_at: now,
            updated_at: now,
        })
        .await;

    // Active running execution on ticket_code (makes agent_codex Busy).
    let exec_running = ExecutionRecord::from_persisted(
        ExecutionId::new("exec_run_1").unwrap(),
        org_a.clone(),
        goal_a.clone(),
        ticket_code.clone(),
        vec![],
        agent_codex.clone(),
        None,
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    backend
        .seed_execution(ExecutionRunRecord {
            record: exec_running,
            started_at: now - ChronoDuration::minutes(12),
            updated_at: now,
            finished_at: None,
        })
        .await;

    // Pending question + decision card on ticket_code.
    let card_id = DecisionCardId::new("card_1").unwrap();
    let card = DecisionCard::new(
        card_id.clone(),
        org_a.clone(),
        project_a.clone(),
        "Confirm saved-view retention limit",
        DecisionCardKind::ClarificationQuestion {
            question: "Should saved views be org-wide?".into(),
            options: vec!["Yes".into(), "Per user".into()],
        },
    )
    .unwrap()
    .with_context(
        Some(goal_a.clone()),
        Some(ticket_code.clone()),
        Some(agent_codex.clone()),
    )
    .unwrap();
    backend.seed_decision_card(card).await;
    backend
        .seed_pending_question(PendingQuestionRecord {
            id: "q_1".into(),
            org_id: org_a.clone(),
            project_id: project_a.clone(),
            goal_id: Some(goal_a.clone()),
            ticket_id: Some(ticket_code.clone()),
            execution_id: Some(ExecutionId::new("exec_run_1").unwrap()),
            decision_card_id: Some(card_id),
            asked_by: Some(agent_codex.clone()),
            question: "Should saved views be org-wide?".into(),
            options: vec!["Yes".into(), "Per user".into()],
            status: PendingQuestionStatus::Pending,
            answer: None,
            answered_by: None,
            answered_at: None,
            created_at: now,
            updated_at: now,
        })
        .await;

    // Issue a worker bearer token to assert worker tokens are rejected on owner routes.
    let issued_worker = auth
        .issue_worker_token(org_a.clone(), agent_codex.clone(), Some("ci".into()), None)
        .await
        .expect("issue worker token");
    let worker_bearer = issued_worker.bearer_token.expose().to_string();

    let state = AppState::with_auth(config, auth).with_owner_backend(Arc::clone(&backend) as _);
    let app = build_router(state).expect("build router");

    OwnerHarness {
        app,
        backend,
        org_a,
        org_b,
        project_a,
        goal_a,
        ticket_code,
        ticket_blocked,
        ticket_non_code,
        ticket_org_b,
        agent_codex,
        agent_cursor,
        agent_antigravity,
        owner_bearer,
        web_cookie,
        csrf_token,
        worker_bearer,
    }
}

async fn send_json(
    app: &Router,
    method: Method,
    uri: &str,
    auth: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(token) = auth {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let body = if let Some(payload) = body {
        builder = builder.header(header::CONTENT_TYPE, "application/json");
        Body::from(serde_json::to_vec(&payload).unwrap())
    } else {
        Body::empty()
    };
    let response = app
        .clone()
        .oneshot(builder.body(body).unwrap())
        .await
        .expect("serve request");
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, json)
}

#[tokio::test]
async fn owner_endpoints_enforce_authentication_worker_separation_and_csrf() {
    let h = setup_harness().await;

    // Unauthenticated rejected.
    let (status, _) = send_json(&h.app, Method::GET, "/api/v1/dashboard", None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Worker bearer token MUST be rejected on owner endpoints.
    let (status, _) = send_json(
        &h.app,
        Method::GET,
        "/api/v1/tickets",
        Some(&h.worker_bearer),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Web cookie GET succeeds without CSRF.
    let get_resp = h
        .app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::GET)
                .uri("/api/v1/dashboard")
                .header(
                    header::COOKIE,
                    format!("{SESSION_COOKIE_NAME}={}", h.web_cookie),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get_resp.status(), StatusCode::OK);

    // Web cookie mutation WITHOUT CSRF fails with 403.
    let no_csrf_resp = h
        .app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/saved-views")
                .header(
                    header::COOKIE,
                    format!("{SESSION_COOKIE_NAME}={}", h.web_cookie),
                )
                .header(header::ORIGIN, WEB_ORIGIN)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({"name": "Blocked Focus"})).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(no_csrf_resp.status(), StatusCode::FORBIDDEN);

    // Web cookie mutation WITH valid CSRF + Origin succeeds with 201.
    let valid_csrf_resp = h
        .app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/saved-views")
                .header(
                    header::COOKIE,
                    format!("{SESSION_COOKIE_NAME}={}", h.web_cookie),
                )
                .header(header::ORIGIN, WEB_ORIGIN)
                .header(CSRF_HEADER_NAME, &h.csrf_token)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({"name": "Blocked Focus", "layout": "list"}))
                        .unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(valid_csrf_resp.status(), StatusCode::CREATED);
}

#[tokio::test]
async fn dashboard_aggregates_attention_three_runtime_pulse_and_goal_guardrails() {
    let h = setup_harness().await;

    let (status, body) = send_json(
        &h.app,
        Method::GET,
        "/api/v1/dashboard",
        Some(&h.owner_bearer),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["org_id"], h.org_a.as_str());
    assert_eq!(body["attention"]["blocked_tickets"], 1);
    assert_eq!(body["attention"]["pending_decisions"], 1);
    assert_eq!(body["attention"]["pending_questions"], 1);
    assert_eq!(body["attention"]["total_attention_count"], 3);

    // Agent pulse must report exactly the 3 canonical runtimes.
    let runtimes = body["agent_pulse"]["by_runtime"]
        .as_array()
        .expect("by_runtime array");
    assert_eq!(runtimes.len(), 3);
    assert_eq!(body["agent_pulse"]["total_agents"], 3);
    assert_eq!(body["agent_pulse"]["busy"], 1);
    assert_eq!(body["agent_pulse"]["idle"], 1);
    assert_eq!(body["agent_pulse"]["offline"], 1);
    assert_eq!(body["agent_pulse"]["online"], 2);
    assert_eq!(
        body["agent_pulse"]["active_executions"]
            .as_array()
            .unwrap()
            .len(),
        1
    );

    // Active goal includes default 4h / 15 / 3 guardrails and current usage.
    let goals = body["active_goals"].as_array().expect("active_goals");
    assert_eq!(goals.len(), 1);
    assert_eq!(goals[0]["id"], h.goal_a.as_str());
    assert_eq!(goals[0]["guardrails"]["max_active_secs"], 14400);
    assert_eq!(goals[0]["guardrails"]["max_attempts"], 15);
    assert_eq!(goals[0]["guardrails"]["max_review_rounds"], 3);
    assert_eq!(goals[0]["usage"]["active_secs"], 3600);
    assert_eq!(goals[0]["usage"]["attempts"], 4);

    // 6 canonical stage counts.
    assert_eq!(body["stage_counts"].as_array().unwrap().len(), 6);
}

#[tokio::test]
async fn tickets_list_create_detail_patch_and_org_isolation() {
    let h = setup_harness().await;

    // Org-wide default lists org_alpha tickets and excludes org_beta.
    let (status, list) = send_json(
        &h.app,
        Method::GET,
        "/api/v1/tickets",
        Some(&h.owner_bearer),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(list["total"], 4);
    let ids: Vec<&str> = list["tickets"]
        .as_array()
        .unwrap()
        .iter()
        .map(|t| t["id"].as_str().unwrap())
        .collect();
    assert!(!ids.contains(&h.ticket_org_b.as_str()));

    // Blocked-only filter.
    let (status, blocked_list) = send_json(
        &h.app,
        Method::GET,
        "/api/v1/tickets?blocked_only=true",
        Some(&h.owner_bearer),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(blocked_list["total"], 1);
    assert_eq!(blocked_list["tickets"][0]["id"], h.ticket_blocked.as_str());
    assert_eq!(
        blocked_list["tickets"][0]["blocker"]["reason"],
        "Awaiting OIDC redirect approval"
    );

    // Cross-org isolation on detail endpoint fails closed with 404.
    let (status, _) = send_json(
        &h.app,
        Method::GET,
        &format!("/api/v1/tickets/{}", h.ticket_org_b),
        Some(&h.owner_bearer),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Explicit org_id=org_beta returns org_beta's ticket.
    let (status, beta_detail) = send_json(
        &h.app,
        Method::GET,
        &format!("/api/v1/tickets/{}?org_id={}", h.ticket_org_b, h.org_b),
        Some(&h.owner_bearer),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(beta_detail["ticket"]["id"], h.ticket_org_b.as_str());

    // Quick-create rejects illegal initial stage (`in_progress`).
    let (status, _) = send_json(
        &h.app,
        Method::POST,
        "/api/v1/tickets",
        Some(&h.owner_bearer),
        Some(json!({
            "project_id": h.project_a.as_str(),
            "goal_id": h.goal_a.as_str(),
            "title": "Invalid initial stage",
            "stage": "in_progress"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Quick-create into `ready` succeeds with 201.
    let (status, created) = send_json(
        &h.app,
        Method::POST,
        "/api/v1/tickets",
        Some(&h.owner_bearer),
        Some(json!({
            "project_id": h.project_a.as_str(),
            "goal_id": h.goal_a.as_str(),
            "title": "Add keyboard shortcuts to Kanban",
            "description": "Support Cmd+K and Escape",
            "kind": "code",
            "stage": "ready",
            "assigned_agent_id": h.agent_antigravity.as_str()
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(created["stage"], "ready");
    assert_eq!(created["assigned_agent_id"], h.agent_antigravity.as_str());
    let created_id = created["id"].as_str().unwrap().to_string();

    // Ticket detail returns executions, pending questions, child tickets.
    let (status, detail) = send_json(
        &h.app,
        Method::GET,
        &format!("/api/v1/tickets/{}", h.ticket_code),
        Some(&h.owner_bearer),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(detail["executions"].as_array().unwrap().len(), 1);
    assert_eq!(detail["pending_questions"].as_array().unwrap().len(), 1);
    assert_eq!(detail["child_tickets"].as_array().unwrap().len(), 1);

    // PATCH updates title and clears assigned agent.
    let (status, patched) = send_json(
        &h.app,
        Method::PATCH,
        &format!("/api/v1/tickets/{created_id}"),
        Some(&h.owner_bearer),
        Some(json!({
            "title": "Add keyboard shortcuts to Kanban v2",
            "clear_assigned_agent": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(patched["title"], "Add keyboard shortcuts to Kanban v2");
    assert!(patched.get("assigned_agent_id").is_none());

    // PATCH updates blocker metadata on a blocked ticket while keeping prior_stage.
    let (status, patched_blocked) = send_json(
        &h.app,
        Method::PATCH,
        &format!("/api/v1/tickets/{}", h.ticket_blocked),
        Some(&h.owner_bearer),
        Some(json!({
            "blocker": {
                "reason": "Waiting on DNS verification",
                "owner": "infra",
                "next_action": "Verify TXT record"
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        patched_blocked["blocker"]["reason"],
        "Waiting on DNS verification"
    );
    assert_eq!(patched_blocked["blocker"]["prior_stage"], "ready");
}

#[tokio::test]
async fn stage_transitions_enforce_blocker_prior_stage_and_completion_gates() {
    let h = setup_harness().await;

    // Blocking without blocker metadata fails with 400.
    let (status, _) = send_json(
        &h.app,
        Method::POST,
        &format!("/api/v1/tickets/{}/stage", h.ticket_code),
        Some(&h.owner_bearer),
        Some(json!({ "target_stage": "blocked" })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Blocking from InProgress records prior_stage = in_progress.
    let (status, blocked) = send_json(
        &h.app,
        Method::POST,
        &format!("/api/v1/tickets/{}/stage", h.ticket_code),
        Some(&h.owner_bearer),
        Some(json!({
            "target_stage": "blocked",
            "blocker": {
                "reason": "Upstream rate limit",
                "owner": "owner",
                "next_action": "Retry after cooldown"
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(blocked["stage"], "blocked");
    assert_eq!(blocked["blocker"]["prior_stage"], "in_progress");

    // Unblocking with omitted target_stage restores prior_stage (`in_progress`) and clears blocker.
    let (status, restored) = send_json(
        &h.app,
        Method::POST,
        &format!("/api/v1/tickets/{}/stage", h.ticket_code),
        Some(&h.owner_bearer),
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(restored["stage"], "in_progress");
    assert!(restored.get("blocker").is_none());

    // Unblocking `ticket_blocked` (prior_stage: ready) directly to `in_review` steps cleanly.
    let (status, moved) = send_json(
        &h.app,
        Method::POST,
        &format!("/api/v1/tickets/{}/stage", h.ticket_blocked),
        Some(&h.owner_bearer),
        Some(json!({ "target_stage": "in_review" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(moved["stage"], "in_review");

    // Code ticket completion without approved review gate fails with 409.
    let (status, _) = send_json(
        &h.app,
        Method::POST,
        &format!("/api/v1/tickets/{}/stage", h.ticket_blocked),
        Some(&h.owner_bearer),
        Some(json!({
            "target_stage": "done",
            "pr_merged": true,
            "verified": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    // Seed an approved review gate for `ticket_blocked`, then completion succeeds.
    let sha = GitCommitSha::parse("a".repeat(40)).unwrap();
    let pr = PullRequestRef::new(RepoIdentifier::parse("acme/dispatch").unwrap(), 42).unwrap();
    let mut gate =
        ReviewGate::new(pr.clone(), "author", sha.clone(), ReviewPolicy::default()).unwrap();
    gate.record_review_for_current_generation(
        ReviewRecord::new(
            ReviewId::new("rev_42").unwrap(),
            pr,
            "reviewer",
            sha,
            ReviewVerdict::Approve,
            1,
            "LGTM",
        )
        .unwrap(),
    )
    .unwrap();
    h.backend
        .seed_review_gate(h.org_a.clone(), Some(h.ticket_blocked.clone()), gate)
        .await;

    let (status, done_code) = send_json(
        &h.app,
        Method::POST,
        &format!("/api/v1/tickets/{}/stage", h.ticket_blocked),
        Some(&h.owner_bearer),
        Some(json!({
            "target_stage": "done",
            "pr_merged": true,
            "verified": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(done_code["stage"], "done");

    // Transitioning out of `done` is rejected with 409.
    let (status, _) = send_json(
        &h.app,
        Method::POST,
        &format!("/api/v1/tickets/{}/stage", h.ticket_blocked),
        Some(&h.owner_bearer),
        Some(json!({ "target_stage": "in_progress" })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    // Non-code ticket completes from InProgress when `verified: true` (rejected when false).
    let (status, _) = send_json(
        &h.app,
        Method::POST,
        &format!("/api/v1/tickets/{}/stage", h.ticket_non_code),
        Some(&h.owner_bearer),
        Some(json!({ "target_stage": "done", "verified": false })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    let (status, done_non_code) = send_json(
        &h.app,
        Method::POST,
        &format!("/api/v1/tickets/{}/stage", h.ticket_non_code),
        Some(&h.owner_bearer),
        Some(json!({ "target_stage": "done", "verified": true })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(done_non_code["stage"], "done");
}

#[tokio::test]
async fn stop_ticket_global_search_and_saved_views_crud() {
    let h = setup_harness().await;

    // Stop Ticket records ticket stop control and cancels active execution.
    let (status, stopped) = send_json(
        &h.app,
        Method::POST,
        &format!("/api/v1/tickets/{}/stop", h.ticket_code),
        Some(&h.owner_bearer),
        Some(json!({ "reason": "Pausing to review design" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(stopped["scope"], "ticket");
    assert_eq!(stopped["affected_executions"], 1);

    let (status, detail) = send_json(
        &h.app,
        Method::GET,
        &format!("/api/v1/tickets/{}", h.ticket_code),
        Some(&h.owner_bearer),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(detail["ticket"]["stopped"], true);
    assert_eq!(detail["executions"][0]["outcome"], "cancelling");
    assert_eq!(detail["stop_controls"].as_array().unwrap().len(), 1);

    // Global search matches tickets, goals, projects, agents within org_alpha only.
    let (status, _) = send_json(
        &h.app,
        Method::GET,
        "/api/v1/search?q=",
        Some(&h.owner_bearer),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, search) = send_json(
        &h.app,
        Method::GET,
        "/api/v1/search?q=Codex",
        Some(&h.owner_bearer),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(search["agents"].as_array().unwrap().len(), 1);
    assert_eq!(search["agents"][0]["id"], h.agent_codex.as_str());

    // Search for org_beta ticket under default org returns zero hits.
    let (status, beta_search) = send_json(
        &h.app,
        Method::GET,
        "/api/v1/search?q=Confidential",
        Some(&h.owner_bearer),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert!(beta_search["tickets"].as_array().unwrap().is_empty());

    // Saved views CRUD.
    let (status, created_view) = send_json(
        &h.app,
        Method::POST,
        "/api/v1/saved-views",
        Some(&h.owner_bearer),
        Some(json!({
            "name": "Blocked Code Items",
            "layout": "board",
            "filters": {
                "project_id": h.project_a.as_str(),
                "kind": "code",
                "blocked_only": true
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    let view_id = created_view["id"].as_str().unwrap().to_string();

    let (status, list_views) = send_json(
        &h.app,
        Method::GET,
        "/api/v1/saved-views",
        Some(&h.owner_bearer),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(list_views["views"].as_array().unwrap().len(), 1);
    assert_eq!(list_views["views"][0]["id"], view_id);

    // Cross-org delete fails closed with 404.
    let (status, _) = send_json(
        &h.app,
        Method::DELETE,
        &format!("/api/v1/saved-views/{view_id}?org_id={}", h.org_b),
        Some(&h.owner_bearer),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Same-org delete succeeds.
    let (status, deleted) = send_json(
        &h.app,
        Method::DELETE,
        &format!("/api/v1/saved-views/{view_id}"),
        Some(&h.owner_bearer),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(deleted["deleted"], true);

    // Deleting again returns 404.
    let (status, _) = send_json(
        &h.app,
        Method::DELETE,
        &format!("/api/v1/saved-views/{view_id}"),
        Some(&h.owner_bearer),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Silence unused field warning check for `agent_cursor`.
    assert_eq!(h.agent_cursor.as_str(), "agent_cursor");
}

#[tokio::test]
async fn council_review_regressions_atomic_patch_multi_pr_gates_goal_status_and_severity_truncation()
 {
    let h = setup_harness().await;
    let now = Utc::now();

    // 1. Multi-PR review-gate check: one approved PR + one locked PR (changes requested) MUST fail.
    let (status, _) = send_json(
        &h.app,
        Method::POST,
        &format!("/api/v1/tickets/{}/stage", h.ticket_code),
        Some(&h.owner_bearer),
        Some(json!({ "target_stage": "in_review" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);

    let repo = RepoIdentifier::parse("acme/dispatch").unwrap();
    let sha1 = GitCommitSha::parse("a".repeat(40)).unwrap();
    let pr1 = PullRequestRef::new(repo.clone(), 501).unwrap();
    let mut gate1 =
        ReviewGate::new(pr1.clone(), "author", sha1.clone(), ReviewPolicy::default()).unwrap();
    gate1
        .record_review_for_current_generation(
            ReviewRecord::new(
                ReviewId::new("rev_501_ok").unwrap(),
                pr1,
                "reviewer1",
                sha1.clone(),
                ReviewVerdict::Approve,
                1,
                "approved",
            )
            .unwrap(),
        )
        .unwrap();
    h.backend
        .seed_review_gate(h.org_a.clone(), Some(h.ticket_code.clone()), gate1)
        .await;

    let pr2 = PullRequestRef::new(repo, 502).unwrap();
    let mut gate2 =
        ReviewGate::new(pr2.clone(), "author", sha1.clone(), ReviewPolicy::default()).unwrap();
    gate2
        .record_review_for_current_generation(
            ReviewRecord::new(
                ReviewId::new("rev_502_rc").unwrap(),
                pr2.clone(),
                "reviewer2",
                sha1.clone(),
                ReviewVerdict::RequestChanges,
                1,
                "needs fix",
            )
            .unwrap(),
        )
        .unwrap();
    h.backend
        .seed_review_gate(h.org_a.clone(), Some(h.ticket_code.clone()), gate2.clone())
        .await;

    // 2. Atomic PATCH rollback: title + assignee + rejected Done transition must NOT persist
    // partial title/assignee changes.
    let (status, _) = send_json(
        &h.app,
        Method::PATCH,
        &format!("/api/v1/tickets/{}", h.ticket_code),
        Some(&h.owner_bearer),
        Some(json!({
            "title": "Partial update that must roll back",
            "clear_assigned_agent": true,
            "stage": "done",
            "pr_merged": true,
            "verified": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);

    let (status, after_failed_patch) = send_json(
        &h.app,
        Method::GET,
        &format!("/api/v1/tickets/{}", h.ticket_code),
        Some(&h.owner_bearer),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        after_failed_patch["ticket"]["title"],
        "Build owner workspace API"
    );
    assert_eq!(
        after_failed_patch["ticket"]["assigned_agent_id"],
        h.agent_codex.as_str()
    );
    assert_eq!(after_failed_patch["ticket"]["stage"], "in_review");

    // Once sibling PR #502 is also approved, completing the code ticket succeeds.
    gate2
        .record_review_for_current_generation(
            ReviewRecord::new(
                ReviewId::new("rev_502_ok").unwrap(),
                pr2,
                "reviewer2",
                sha1,
                ReviewVerdict::Approve,
                2,
                "fixed",
            )
            .unwrap(),
        )
        .unwrap();
    h.backend
        .seed_review_gate(h.org_a.clone(), Some(h.ticket_code.clone()), gate2)
        .await;

    let (status, completed) = send_json(
        &h.app,
        Method::POST,
        &format!("/api/v1/tickets/{}/stage", h.ticket_code),
        Some(&h.owner_bearer),
        Some(json!({
            "target_stage": "done",
            "pr_merged": true,
            "verified": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(completed["stage"], "done");

    // 3. create_ticket rejects Completed and Cancelled goals (409) while allowing Paused goals.
    let goal_completed = GoalId::new("goal_done_1").unwrap();
    let goal_cancelled = GoalId::new("goal_cancel_1").unwrap();
    let goal_paused = GoalId::new("goal_paused_1").unwrap();
    for (id, status_val) in [
        (&goal_completed, GoalStatus::Completed),
        (&goal_cancelled, GoalStatus::Cancelled),
        (&goal_paused, GoalStatus::Paused),
    ] {
        h.backend
            .seed_goal(GoalRecord {
                id: id.clone(),
                org_id: h.org_a.clone(),
                project_id: h.project_a.clone(),
                title: format!("Goal {}", id.as_str()),
                description: String::new(),
                status: status_val,
                usage: GoalUsage::default(),
                created_at: now,
                updated_at: now,
            })
            .await;
    }

    for terminal_goal in [&goal_completed, &goal_cancelled] {
        let (status, _) = send_json(
            &h.app,
            Method::POST,
            "/api/v1/tickets",
            Some(&h.owner_bearer),
            Some(json!({
                "project_id": h.project_a.as_str(),
                "goal_id": terminal_goal.as_str(),
                "title": "Must be rejected"
            })),
        )
        .await;
        assert_eq!(status, StatusCode::CONFLICT);
    }

    let (status, paused_created) = send_json(
        &h.app,
        Method::POST,
        "/api/v1/tickets",
        Some(&h.owner_bearer),
        Some(json!({
            "project_id": h.project_a.as_str(),
            "goal_id": goal_paused.as_str(),
            "title": "Allowed planning ticket on paused goal"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(paused_created["goal_id"], goal_paused.as_str());

    // 4. Dashboard attention truncation preserves High-severity goal stops ahead of 25+ Medium items.
    for i in 0..30 {
        h.backend
            .seed_pending_question(PendingQuestionRecord {
                id: format!("q_bulk_{i:02}"),
                org_id: h.org_a.clone(),
                project_id: h.project_a.clone(),
                goal_id: Some(h.goal_a.clone()),
                ticket_id: Some(h.ticket_blocked.clone()),
                execution_id: None,
                decision_card_id: None,
                asked_by: Some(h.agent_codex.clone()),
                question: format!("Bulk question {i}"),
                options: vec![],
                status: PendingQuestionStatus::Pending,
                answer: None,
                answered_by: None,
                answered_at: None,
                created_at: now,
                updated_at: now,
            })
            .await;
    }
    h.backend
        .seed_goal_stop(
            h.org_a.clone(),
            h.goal_a.clone(),
            dispatch_core::StopControl::new(dispatch_core::StopScope::Goal, "Emergency goal halt")
                .unwrap(),
        )
        .await;

    let (status, dash) = send_json(
        &h.app,
        Method::GET,
        "/api/v1/dashboard",
        Some(&h.owner_bearer),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let items = dash["attention"]["items"].as_array().unwrap();
    assert_eq!(items.len(), 25);
    let expected_goal_stop_id = format!("stop_goal:{}", h.goal_a.as_str());
    assert!(
        items
            .iter()
            .any(|item| item["id"] == expected_goal_stop_id.as_str()),
        "high-severity goal stop must not be truncated behind medium-severity items"
    );
}

#[tokio::test]
async fn blocker_metadata_rejected_for_non_blocked_transitions() {
    let h = setup_harness().await;

    let blocker_payload = json!({
        "reason": "Unexpected blocker payload",
        "owner": "owner",
        "next_action": "Should be rejected"
    });

    // 1. POST /stage omitting target_stage (prior_stage restore) rejects blocker metadata with 400
    //    and leaves the ticket blocked with its original blocker intact.
    let (status, _) = send_json(
        &h.app,
        Method::POST,
        &format!("/api/v1/tickets/{}/stage", h.ticket_blocked),
        Some(&h.owner_bearer),
        Some(json!({ "blocker": blocker_payload })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, still_blocked) = send_json(
        &h.app,
        Method::GET,
        &format!("/api/v1/tickets/{}", h.ticket_blocked),
        Some(&h.owner_bearer),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(still_blocked["ticket"]["stage"], "blocked");
    assert_eq!(
        still_blocked["ticket"]["blocker"]["reason"],
        "Awaiting OIDC redirect approval"
    );

    // 2. POST /stage targeting a non-Blocked stage rejects blocker metadata with 400.
    let (status, _) = send_json(
        &h.app,
        Method::POST,
        &format!("/api/v1/tickets/{}/stage", h.ticket_code),
        Some(&h.owner_bearer),
        Some(json!({
            "target_stage": "ready",
            "blocker": blocker_payload
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // 3. PATCH targeting a non-Blocked stage rejects blocker metadata with 400 and leaves stage intact.
    let (status, _) = send_json(
        &h.app,
        Method::PATCH,
        &format!("/api/v1/tickets/{}", h.ticket_code),
        Some(&h.owner_bearer),
        Some(json!({
            "stage": "ready",
            "blocker": blocker_payload
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, unchanged) = send_json(
        &h.app,
        Method::GET,
        &format!("/api/v1/tickets/{}", h.ticket_code),
        Some(&h.owner_bearer),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(unchanged["ticket"]["stage"], "in_progress");

    // 4. PATCH on a missing ticket returns 404 Not Found even when assigned_agent_id is nonexistent
    //    (matching PostgresOwnerBackend's existence-first ordering).
    let (status, _) = send_json(
        &h.app,
        Method::PATCH,
        "/api/v1/tickets/tkt_missing_parity",
        Some(&h.owner_bearer),
        Some(json!({
            "assigned_agent_id": "agent_does_not_exist"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}
