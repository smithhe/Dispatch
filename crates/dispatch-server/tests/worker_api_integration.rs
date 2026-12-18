//! End-to-end integration tests for authenticated `/api/v1/worker/tasks/{ticket_id}/*` endpoints.

use std::collections::HashMap;
use std::sync::Arc;

use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode, header};
use chrono::Utc;
use dispatch_core::{
    ActionType, Agent, AgentId, AgentStatus, BlockerState, ExecutionId, ExecutionOutcome,
    ExecutionRecord, GitCommitSha, OrgId, Organization, PolicyScope, ProductId, ProductPolicy,
    ProjectId, ProjectScope, ProjectUsage, PullRequestRef, RepoIdentifier, ReviewGate, ReviewId,
    ReviewPolicy, ReviewRecord, ReviewVerdict, RuntimeKind, ServerConfig, StopControl, StopScope,
    SubtaskScope, TargetEnvironment, Team, TeamId, TicketId, TicketKind, TicketStage,
    TicketWorkflow,
};
use dispatch_server::db::{ProjectRecord, ProjectStatus, TicketRecord};
use dispatch_server::storage::{ArtifactStore, ArtifactStoreOptions};
use dispatch_server::worker::InMemoryWorkerBackend;
use dispatch_server::{AppState, build_router};
use serde_json::{Value, json};
use tower::ServiceExt;

struct TestHarness {
    app: Router,
    state: AppState,
    backend: Arc<InMemoryWorkerBackend>,
    artifacts: Arc<ArtifactStore>,
    org_id: OrgId,
    product_id: ProductId,
    project_id: ProjectId,
    ticket_id: TicketId,
    other_ticket_id: TicketId,
    lead_id: AgentId,
    worker_id: AgentId,
    peer_id: AgentId,
    disabled_id: AgentId,
    other_org_agent_id: AgentId,
    execution_id: ExecutionId,
    worker_token: String,
    lead_token: String,
    peer_token: String,
    other_org_token: String,
}

async fn setup_harness() -> TestHarness {
    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env.insert("OBJECT_STORE_PREFIX".into(), "test-artifacts".into());
    let config = ServerConfig::from_map(&env).expect("valid config");

    let artifacts = Arc::new(
        ArtifactStore::from_config_with_options(
            &config.object_store,
            ArtifactStoreOptions::default().with_extra_secrets(["synthetic-b2-secret-value-999"]),
        )
        .expect("in-memory artifact store"),
    );
    let backend = Arc::new(InMemoryWorkerBackend::new());

    let org_id = OrgId::new("org_alpha").unwrap();
    let other_org_id = OrgId::new("org_beta").unwrap();
    let team_id = TeamId::new("team_core").unwrap();
    let other_team_id = TeamId::new("team_beta").unwrap();
    let product_id = ProductId::new("prod_api").unwrap();
    let project_id = ProjectId::new("project_1").unwrap();
    let ticket_id = TicketId::new("ticket_1").unwrap();
    let other_ticket_id = TicketId::new("ticket_2").unwrap();
    let lead_id = AgentId::new("agent_lead").unwrap();
    let worker_id = AgentId::new("agent_worker").unwrap();
    let peer_id = AgentId::new("agent_peer").unwrap();
    let disabled_id = AgentId::new("agent_disabled").unwrap();
    let other_org_agent_id = AgentId::new("agent_beta").unwrap();
    let execution_id = ExecutionId::new("exec_1").unwrap();

    backend
        .seed_organization(Organization::new(org_id.clone(), "Alpha", "alpha").unwrap())
        .await
        .unwrap();
    backend
        .seed_organization(Organization::new(other_org_id.clone(), "Beta", "beta").unwrap())
        .await
        .unwrap();
    backend
        .seed_team(Team::new(team_id.clone(), org_id.clone(), "Core", "CORE").unwrap())
        .await
        .unwrap();
    backend
        .seed_team(Team::new(other_team_id.clone(), other_org_id.clone(), "Beta", "BETA").unwrap())
        .await
        .unwrap();

    let lead = Agent::new(
        lead_id.clone(),
        org_id.clone(),
        team_id.clone(),
        "Lead Coordinator",
        "coordinator",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_permissions([
        ActionType::ReadRepo,
        ActionType::OpenPullRequest,
        ActionType::ManageTickets,
    ]);

    let worker = Agent::new(
        worker_id.clone(),
        org_id.clone(),
        team_id.clone(),
        "Primary Engineer",
        "engineer",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_manager(lead_id.clone())
    .unwrap()
    .with_permissions([
        ActionType::ReadRepo,
        ActionType::PushCode,
        ActionType::OpenPullRequest,
        ActionType::RunTests,
    ]);

    let peer = Agent::new(
        peer_id.clone(),
        org_id.clone(),
        team_id.clone(),
        "Security Reviewer",
        "reviewer",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_manager(lead_id.clone())
    .unwrap()
    .with_permissions([ActionType::ReadRepo, ActionType::RunTests]);

    let disabled = Agent::new(
        disabled_id.clone(),
        org_id.clone(),
        team_id.clone(),
        "Retired Bot",
        "engineer",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_manager(lead_id.clone())
    .unwrap()
    .with_status(AgentStatus::Disabled);

    let other_org_agent = Agent::new(
        other_org_agent_id.clone(),
        other_org_id.clone(),
        other_team_id.clone(),
        "Beta Engineer",
        "engineer",
        RuntimeKind::Codex,
    )
    .unwrap()
    .with_permissions([ActionType::ReadRepo]);

    backend.seed_agent(lead).await.unwrap();
    backend.seed_agent(worker.clone()).await.unwrap();
    backend.seed_agent(peer).await.unwrap();
    backend.seed_agent(disabled).await.unwrap();
    backend.seed_agent(other_org_agent).await.unwrap();

    let allowed_repo = RepoIdentifier::parse("example-org/dispatch-demo").unwrap();
    let product_scope = PolicyScope::new(
        [allowed_repo.clone()],
        [
            TargetEnvironment::development(),
            TargetEnvironment::staging(),
        ],
        [
            ActionType::ReadRepo,
            ActionType::CreateBranch,
            ActionType::PushCode,
            ActionType::OpenPullRequest,
            ActionType::RunTests,
        ],
    )
    .unwrap();
    let product_policy =
        ProductPolicy::new(org_id.clone(), product_id.clone(), product_scope.clone());
    backend.seed_product_policy(product_policy.clone()).await;

    let now = Utc::now();
    backend
        .seed_project(ProjectRecord {
            id: project_id.clone(),
            org_id: org_id.clone(),
            product_id: product_id.clone(),
            title: "Ship worker API".to_string(),
            description: "Implement authenticated worker API endpoints".to_string(),
            status: ProjectStatus::Active,
            usage: ProjectUsage::default(),
            created_at: now,
            updated_at: now,
        })
        .await;

    let project_scope =
        ProjectScope::derive(project_id.clone(), &product_policy, product_scope).unwrap();
    backend.seed_project_scope(project_scope.clone()).await;

    let subtask_scope = SubtaskScope::derive(
        ticket_id.clone(),
        &project_scope,
        PolicyScope::new(
            [allowed_repo],
            [TargetEnvironment::development()],
            [
                ActionType::ReadRepo,
                ActionType::PushCode,
                ActionType::OpenPullRequest,
                ActionType::RunTests,
            ],
        )
        .unwrap(),
    )
    .unwrap();
    backend.seed_subtask_scope(subtask_scope.clone()).await;

    backend
        .seed_ticket(TicketRecord {
            id: ticket_id.clone(),
            org_id: org_id.clone(),
            product_id: product_id.clone(),
            project_id: project_id.clone(),
            parent_ticket_id: None,
            assigned_agent_id: Some(worker_id.clone()),
            linear_issue_id: None,
            title: "Implement worker endpoints".to_string(),
            description: "Build all seven worker HTTP handlers".to_string(),
            workflow: TicketWorkflow::new_with_kind(TicketStage::InProgress, TicketKind::Code)
                .unwrap(),
            created_at: now,
            updated_at: now,
        })
        .await;

    backend
        .seed_ticket(TicketRecord {
            id: other_ticket_id.clone(),
            org_id: org_id.clone(),
            product_id: product_id.clone(),
            project_id: project_id.clone(),
            parent_ticket_id: None,
            assigned_agent_id: Some(lead_id.clone()),
            linear_issue_id: None,
            title: "Lead-owned ticket".to_string(),
            description: "Assigned to lead".to_string(),
            workflow: TicketWorkflow::new_with_kind(TicketStage::InProgress, TicketKind::Code)
                .unwrap(),
            created_at: now,
            updated_at: now,
        })
        .await;

    let exec_record = ExecutionRecord::from_persisted(
        execution_id.clone(),
        org_id.clone(),
        project_id.clone(),
        ticket_id.clone(),
        Vec::new(),
        worker_id.clone(),
        None,
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    backend.seed_execution(exec_record, now).await;

    let state = AppState::new(config)
        .with_worker_backend(backend.clone())
        .with_artifact_store(artifacts.clone());

    let worker_token = state
        .auth
        .issue_worker_token(
            org_id.clone(),
            worker_id.clone(),
            Some("worker".into()),
            None,
        )
        .await
        .unwrap()
        .bearer_token
        .expose()
        .to_string();
    let lead_token = state
        .auth
        .issue_worker_token(org_id.clone(), lead_id.clone(), Some("lead".into()), None)
        .await
        .unwrap()
        .bearer_token
        .expose()
        .to_string();
    let peer_token = state
        .auth
        .issue_worker_token(org_id.clone(), peer_id.clone(), Some("peer".into()), None)
        .await
        .unwrap()
        .bearer_token
        .expose()
        .to_string();
    let other_org_token = state
        .auth
        .issue_worker_token(
            other_org_id.clone(),
            other_org_agent_id.clone(),
            Some("beta".into()),
            None,
        )
        .await
        .unwrap()
        .bearer_token
        .expose()
        .to_string();

    let app = build_router(state.clone()).expect("build router");

    TestHarness {
        app,
        state,
        backend,
        artifacts,
        org_id,
        product_id,
        project_id,
        ticket_id,
        other_ticket_id,
        lead_id,
        worker_id,
        peer_id,
        disabled_id,
        other_org_agent_id,
        execution_id,
        worker_token,
        lead_token,
        peer_token,
        other_org_token,
    }
}

async fn send_json(
    app: &Router,
    method: Method,
    uri: &str,
    token: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(uri);
    if let Some(tok) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {tok}"));
    }
    let req = if let Some(payload) = body {
        builder
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from(payload.to_string()))
            .unwrap()
    } else {
        builder.body(Body::empty()).unwrap()
    };

    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), usize::MAX).await.unwrap();
    let parsed: Value = serde_json::from_slice(&bytes).expect("valid json response");
    (status, parsed)
}

#[tokio::test]
async fn context_endpoint_enforces_auth_isolation_and_returns_full_task_context() {
    let h = setup_harness().await;
    let uri = format!("/api/v1/worker/tasks/{}/context", h.ticket_id);

    // Unauthenticated rejected with 401.
    let (status, _) = send_json(&h.app, Method::GET, &uri, None, None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);

    // Cross-org worker gets 404 (never leaks ticket existence).
    let (status, _) = send_json(&h.app, Method::GET, &uri, Some(&h.other_org_token), None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // Different agent in same org gets 403.
    let (status, body) = send_json(&h.app, Method::GET, &uri, Some(&h.peer_token), None).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "forbidden");

    // Authorized worker gets full context.
    let (status, body) = send_json(&h.app, Method::GET, &uri, Some(&h.worker_token), None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["ticket"]["id"], h.ticket_id.as_str());
    assert_eq!(body["ticket"]["stage"], "in_progress");
    assert_eq!(body["project"]["id"], h.project_id.as_str());
    assert_eq!(body["active_execution_id"], h.execution_id.as_str());
    assert_eq!(body["directives"]["should_stop"], false);
    assert_eq!(
        body["effective_scope"]["repositories"][0],
        "example-org/dispatch-demo"
    );

    // Blocked ticket exposes prior_stage in context.
    let blocked_ticket_id = TicketId::new("ticket_blocked").unwrap();
    let now = Utc::now();
    h.backend
        .seed_ticket(TicketRecord {
            id: blocked_ticket_id.clone(),
            org_id: h.org_id.clone(),
            product_id: h.product_id.clone(),
            project_id: h.project_id.clone(),
            parent_ticket_id: None,
            assigned_agent_id: Some(h.worker_id.clone()),
            linear_issue_id: None,
            title: "Blocked work".to_string(),
            description: "Waiting on clarification".to_string(),
            workflow: TicketWorkflow::new_blocked(BlockerState {
                reason: "Need confirmation".to_string(),
                owner: "operator".to_string(),
                next_action: "Reply to question".to_string(),
                prior_stage: TicketStage::InProgress,
            })
            .unwrap(),
            created_at: now,
            updated_at: now,
        })
        .await;
    let blocked_uri = format!("/api/v1/worker/tasks/{blocked_ticket_id}/context");
    let (status, blocked_body) = send_json(
        &h.app,
        Method::GET,
        &blocked_uri,
        Some(&h.worker_token),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(blocked_body["ticket"]["stage"], "blocked");
    assert_eq!(blocked_body["ticket"]["prior_stage"], "in_progress");

    // Revoked worker token is rejected immediately.
    let revoked_issued = h
        .state
        .auth
        .issue_worker_token(h.org_id.clone(), h.worker_id.clone(), None, None)
        .await
        .unwrap();
    let revoked_bearer = revoked_issued.bearer_token.expose().to_string();
    assert!(
        h.state
            .auth
            .revoke_worker_token(&revoked_issued.record.token_id)
            .await
            .unwrap()
    );
    let (status, _) = send_json(&h.app, Method::GET, &uri, Some(&revoked_bearer), None).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn progress_endpoint_records_usage_and_surfaces_stop_ticket_and_stop_project_directives() {
    let h = setup_harness().await;
    let uri = format!("/api/v1/worker/tasks/{}/progress", h.ticket_id);

    // Negative elapsed delta is rejected.
    let (status, _) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "note": "invalid negative",
            "elapsed_secs_delta": -5
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Unknown field is rejected by deny_unknown_fields.
    let (status, _) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "note": "working",
            "elapsed_secs_delta": 10,
            "extra_field": true
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Happy path increments project active_secs.
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "note": "Ran unit tests",
            "elapsed_secs_delta": 120,
            "percent_complete": 45
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["project_usage"]["active_secs"], 120);
    assert_eq!(body["directives"]["should_stop"], false);

    // Heartbeat with an idempotency_key records delta once and ignores duplicate replays.
    let (status, first) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "note": "Idempotent heartbeat",
            "elapsed_secs_delta": 25,
            "idempotency_key": "hb-req-001"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(first["project_usage"]["active_secs"], 145);

    let (status, replay) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "note": "Idempotent heartbeat retry",
            "elapsed_secs_delta": 25,
            "idempotency_key": "hb-req-001"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(replay["project_usage"]["active_secs"], 145);
    assert_eq!(replay["directives"]["should_stop"], false);

    // Retrying the same idempotency_key after the active execution completes (Some(exec_id) -> None)
    // still deduplicates on (org_id, ticket_id, idempotency_key) without double-counting.
    let completed_exec = ExecutionRecord::from_persisted(
        h.execution_id.clone(),
        h.org_id.clone(),
        h.project_id.clone(),
        h.ticket_id.clone(),
        Vec::new(),
        h.worker_id.clone(),
        None,
        ExecutionOutcome::Completed,
        None,
        None,
        None,
    )
    .unwrap();
    h.backend.seed_execution(completed_exec, Utc::now()).await;
    let (status, post_exec_replay) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "note": "Retry after execution completed",
            "elapsed_secs_delta": 25,
            "idempotency_key": "hb-req-001"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(post_exec_replay["project_usage"]["active_secs"], 145);

    // Restore running execution for subsequent stop-directive assertions.
    let running_exec = ExecutionRecord::from_persisted(
        h.execution_id.clone(),
        h.org_id.clone(),
        h.project_id.clone(),
        h.ticket_id.clone(),
        Vec::new(),
        h.worker_id.clone(),
        None,
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    h.backend.seed_execution(running_exec, Utc::now()).await;

    // Invalid idempotency_key (blank / whitespace) rejected with 400.
    let (status, _) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "note": "Bad idempotency key",
            "elapsed_secs_delta": 5,
            "idempotency_key": "bad key with spaces"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Stop Ticket is observed immediately on next heartbeat.
    h.backend
        .set_ticket_stop(
            h.org_id.clone(),
            h.ticket_id.clone(),
            StopControl::new(StopScope::Ticket, "Pause for review").unwrap(),
        )
        .await
        .unwrap();
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "note": "Heartbeat after ticket stop",
            "elapsed_secs_delta": 30
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["project_usage"]["active_secs"], 175);
    assert_eq!(body["directives"]["should_stop"], true);
    assert_eq!(body["directives"]["stop_scope"], "ticket");
    assert_eq!(
        body["directives"]["stop_controls"][0]["reason"],
        "Pause for review"
    );

    // Stop Project escalates stop_scope to project.
    h.backend
        .set_project_stop(
            h.org_id.clone(),
            h.project_id.clone(),
            StopControl::new(StopScope::Project, "Project halted by operator").unwrap(),
        )
        .await
        .unwrap();
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "note": "Heartbeat after project stop",
            "elapsed_secs_delta": 0
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["directives"]["should_stop"], true);
    assert_eq!(body["directives"]["stop_scope"], "project");
}

#[tokio::test]
async fn questions_and_consultations_enforce_roster_boundaries_and_delegation_rules() {
    let h = setup_harness().await;

    // Ask question binds to ticket + agent and shows up in /context.
    let q_uri = format!("/api/v1/worker/tasks/{}/questions", h.ticket_id);
    let (status, q_body) = send_json(
        &h.app,
        Method::POST,
        &q_uri,
        Some(&h.worker_token),
        Some(json!({
            "question": "Should we expose pagination cursor in v1?",
            "options": ["Yes", "No"]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(q_body["status"], "pending");

    let ctx_uri = format!("/api/v1/worker/tasks/{}/context", h.ticket_id);
    let (status, ctx_body) =
        send_json(&h.app, Method::GET, &ctx_uri, Some(&h.worker_token), None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ctx_body["pending_questions"].as_array().unwrap().len(), 1);
    assert_eq!(
        ctx_body["pending_questions"][0]["id"],
        q_body["question_id"]
    );

    // Consult same-team peer sharing a reporting manager succeeds.
    let c_uri = format!("/api/v1/worker/tasks/{}/consultations", h.ticket_id);
    let (status, c_body) = send_json(
        &h.app,
        Method::POST,
        &c_uri,
        Some(&h.worker_token),
        Some(json!({
            "target_agent_id": h.peer_id.as_str(),
            "topic": "Review auth boundary",
            "prompt": "Please verify Bearer extraction fails closed.",
            "required_actions": ["read_repo"]
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(c_body["target_agent_id"], h.peer_id.as_str());
    assert_eq!(c_body["target_agent_role"], "reviewer");

    // Manager consulting subordinate succeeds.
    let lead_c_uri = format!("/api/v1/worker/tasks/{}/consultations", h.other_ticket_id);
    let (status, _) = send_json(
        &h.app,
        Method::POST,
        &lead_c_uri,
        Some(&h.lead_token),
        Some(json!({
            "target_agent_id": h.worker_id.as_str(),
            "topic": "Implementation check",
            "prompt": "Confirm test coverage."
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);

    // Upward delegation (worker -> lead manager) is rejected.
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &c_uri,
        Some(&h.worker_token),
        Some(json!({
            "target_agent_id": h.lead_id.as_str(),
            "topic": "Upward attempt",
            "prompt": "Should fail."
        })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "delegation_rejected");

    // Disabled target agent is rejected.
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &c_uri,
        Some(&h.worker_token),
        Some(json!({
            "target_agent_id": h.disabled_id.as_str(),
            "topic": "Disabled target",
            "prompt": "Should fail."
        })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "delegation_rejected");

    // Cross-org target agent is rejected.
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &c_uri,
        Some(&h.worker_token),
        Some(json!({
            "target_agent_id": h.other_org_agent_id.as_str(),
            "topic": "Cross-org target",
            "prompt": "Should fail."
        })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "delegation_rejected");
}

#[tokio::test]
async fn child_tickets_enforce_monotonic_scope_attenuation_and_stop_blocks() {
    let h = setup_harness().await;
    let uri = format!("/api/v1/worker/tasks/{}/child-tickets", h.ticket_id);

    // Narrowed child scope succeeds.
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "title": "Add unit tests",
            "description": "Cover handler validation edge cases",
            "kind": "code",
            "assigned_agent_id": h.peer_id.as_str(),
            "scope": {
                "repositories": ["example-org/dispatch-demo"],
                "environments": [{"name": "development", "tier": "development"}],
                "actions": ["read_repo", "run_tests"]
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(body["ticket"]["parent_ticket_id"], h.ticket_id.as_str());
    assert_eq!(body["ticket"]["project_id"], h.project_id.as_str());
    assert_eq!(
        body["subtask_scope"]["ancestor_ticket_ids"][0],
        h.ticket_id.as_str()
    );

    // Widened repository is rejected with 403 scope_violation.
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "title": "Widened repo attempt",
            "scope": {
                "repositories": ["example-org/unauthorized-repo"],
                "environments": [{"name": "development", "tier": "development"}],
                "actions": ["read_repo"]
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "scope_violation");

    // Widened action (deploy_production) is rejected.
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "title": "Widened action attempt",
            "scope": {
                "repositories": ["example-org/dispatch-demo"],
                "environments": [{"name": "development", "tier": "development"}],
                "actions": ["deploy_production"]
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "scope_violation");

    // Stopping parent ticket blocks creating new child tickets (409).
    h.backend
        .set_ticket_stop(
            h.org_id.clone(),
            h.ticket_id.clone(),
            StopControl::new(StopScope::Ticket, "Halted").unwrap(),
        )
        .await
        .unwrap();
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "title": "Should be blocked by stop"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "ticket_stopped");

    // Clear ticket stop and archive the product -> both HTTP child-ticket creation and direct
    // `InMemoryWorkerBackend::create_child_ticket(..., None, None)` must reject with scope_violation.
    h.backend.clear_ticket_stop(&h.org_id, &h.ticket_id).await;
    h.backend
        .set_product_status(
            h.org_id.clone(),
            h.product_id.clone(),
            dispatch_core::ProductStatus::Archived,
        )
        .await;
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "title": "Should be blocked by archived product"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "scope_violation");

    let direct_child = TicketRecord {
        id: TicketId::new("tkt_child_archived_direct").unwrap(),
        org_id: h.org_id.clone(),
        product_id: h.product_id.clone(),
        project_id: h.project_id.clone(),
        parent_ticket_id: Some(h.ticket_id.clone()),
        assigned_agent_id: None,
        linear_issue_id: None,
        title: "Direct child under archived product".into(),
        description: String::new(),
        workflow: TicketWorkflow::new(TicketStage::Ready).unwrap(),
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    assert!(matches!(
        dispatch_server::worker::WorkerBackend::create_child_ticket(
            h.backend.as_ref(),
            &direct_child,
            None,
            None,
        )
        .await,
        Err(dispatch_server::worker::WorkerError::ScopeViolation(_))
    ));

    // Archived products also block worker-side decision card / question creation via both
    // HTTP `ask_question` and direct `InMemoryWorkerBackend::create_decision_card_and_question`.
    let q_uri = format!("/api/v1/worker/tasks/{}/questions", h.ticket_id);
    let (q_status, q_body) = send_json(
        &h.app,
        Method::POST,
        &q_uri,
        Some(&h.worker_token),
        Some(json!({
            "question": "Should this fail while product is archived?",
            "options": ["Yes", "No"]
        })),
    )
    .await;
    assert_eq!(q_status, StatusCode::FORBIDDEN);
    assert_eq!(q_body["error"], "scope_violation");

    let direct_card = dispatch_core::DecisionCard::new(
        dispatch_core::DecisionCardId::new("card_worker_archived_direct").unwrap(),
        h.org_id.clone(),
        h.product_id.clone(),
        "Direct archived worker card",
        dispatch_core::DecisionCardKind::ClarificationQuestion {
            question: "Should fail?".into(),
            options: vec!["Yes".into()],
        },
    )
    .unwrap();
    let direct_question = dispatch_server::db::PendingQuestionRecord {
        id: "q_worker_archived_direct".into(),
        org_id: h.org_id.clone(),
        product_id: h.product_id.clone(),
        project_id: Some(h.project_id.clone()),
        ticket_id: Some(h.ticket_id.clone()),
        execution_id: None,
        decision_card_id: Some(direct_card.id().clone()),
        asked_by: Some(h.worker_id.clone()),
        question: "Should fail?".into(),
        options: vec!["Yes".into()],
        status: dispatch_server::db::PendingQuestionStatus::Pending,
        answer: None,
        answered_by: None,
        answered_at: None,
        created_at: Utc::now(),
        updated_at: Utc::now(),
    };
    assert!(matches!(
        dispatch_server::worker::WorkerBackend::create_decision_card_and_question(
            h.backend.as_ref(),
            &direct_card,
            &direct_question,
        )
        .await,
        Err(dispatch_server::worker::WorkerError::ScopeViolation(_))
    ));
}

#[tokio::test]
async fn artifact_uploads_redact_secrets_enforce_retention_and_never_leak_storage_credentials() {
    let h = setup_harness().await;
    let uri = format!("/api/v1/worker/tasks/{}/artifacts", h.ticket_id);

    let secret_payload = "Authorization: Bearer super_secret_token_abc123\n\
        extra=synthetic-b2-secret-value-999\n\
        github=ghp_1234567890abcdefghijklmnopqrstuvwxyz1234\n";

    // Upload evidence artifact with secrets.
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "category": "evidence",
            "file_name": "verification.log",
            "content_type": "text/plain",
            "body": secret_payload,
            "label": "CI test output"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(body["retention_class"], "indefinite_evidence");
    assert!(body["expires_at"].is_null());
    assert!(body["redaction_count"].as_u64().unwrap() >= 3);
    let object_key = body["object_key"].as_str().unwrap();
    assert!(object_key.contains("/evidence/"));

    // Verify stored bytes in ArtifactStore are strictly redacted.
    let retrieved = h
        .artifacts
        .get_artifact(object_key, None)
        .await
        .expect("artifact stored");
    let stored_text = retrieved.as_utf8().expect("utf8");
    assert!(stored_text.contains("[REDACTED]"));
    assert!(!stored_text.contains("super_secret_token_abc123"));
    assert!(!stored_text.contains("synthetic-b2-secret-value-999"));
    assert!(!stored_text.contains("ghp_1234567890"));

    // Upload verbose_log artifact has expiration set and logs prefix.
    let (status, log_body) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "category": "verbose_log",
            "file_name": "trace.ndjson",
            "content_type": "application/x-ndjson",
            "body": "{\"event\":\"step\",\"ok\":true}\n"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(log_body["retention_class"], "verbose_log");
    assert!(log_body["expires_at"].is_string());
    assert!(log_body["object_key"].as_str().unwrap().contains("/logs/"));

    // Path traversal file_name is rejected.
    let (status, _) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "category": "evidence",
            "file_name": "../escape.txt",
            "content_type": "text/plain",
            "body": "nope"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Binary image rejected for verbose_log (415).
    let (status, _) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "category": "verbose_log",
            "file_name": "shot.png",
            "content_type": "image/png",
            "encoding": "base64",
            "body": "iVBORw0KGgo="
        })),
    )
    .await;
    assert_eq!(status, StatusCode::UNSUPPORTED_MEDIA_TYPE);
}

#[tokio::test]
async fn pull_request_endpoint_validates_policy_scope_and_advances_review_gate_generation() {
    let h = setup_harness().await;
    let uri = format!("/api/v1/worker/tasks/{}/pull-requests", h.ticket_id);
    let sha1 = GitCommitSha::parse("a".repeat(40)).unwrap();
    let sha2 = GitCommitSha::parse("b".repeat(40)).unwrap();

    // Unauthorized repository rejected with 403 scope_violation.
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "repository": "example-org/forbidden-repo",
            "pr_number": 7,
            "head_sha": sha1.as_str(),
            "base_branch": "main",
            "pr_url": "https://github.com/example-org/forbidden-repo/pull/7"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "scope_violation");

    // Non-HTTPS PR URL rejected with 400.
    let (status, _) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "repository": "example-org/dispatch-demo",
            "pr_number": 42,
            "head_sha": sha1.as_str(),
            "base_branch": "main",
            "pr_url": "http://github.com/example-org/dispatch-demo/pull/42"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // First report creates ReviewGate at head_generation 0.
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "repository": "example-org/dispatch-demo",
            "pr_number": 42,
            "head_sha": sha1.as_str(),
            "base_branch": "main",
            "pr_url": "https://github.com/example-org/dispatch-demo/pull/42"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["created"], true);
    assert_eq!(body["head_advanced"], false);
    assert_eq!(body["head_generation"], 0);
    assert_eq!(body["gate_status"], "blocked");

    // Repeat with same SHA is an idempotent no-op.
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "repository": "example-org/dispatch-demo",
            "pr_number": 42,
            "head_sha": sha1.as_str(),
            "base_branch": "main",
            "pr_url": "https://github.com/example-org/dispatch-demo/pull/42"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["created"], false);
    assert_eq!(body["head_advanced"], false);
    assert_eq!(body["head_generation"], 0);

    // New head SHA advances head_generation to 1.
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &uri,
        Some(&h.worker_token),
        Some(json!({
            "repository": "example-org/dispatch-demo",
            "pr_number": 42,
            "head_sha": sha2.as_str(),
            "base_branch": "main",
            "pr_url": "https://github.com/example-org/dispatch-demo/pull/42"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["created"], false);
    assert_eq!(body["head_advanced"], true);
    assert_eq!(body["head_generation"], 1);
    assert_eq!(body["head_sha"], sha2.as_str());

    // Different ticket cannot hijack PR #42.
    let other_uri = format!("/api/v1/worker/tasks/{}/pull-requests", h.other_ticket_id);
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &other_uri,
        Some(&h.lead_token),
        Some(json!({
            "repository": "example-org/dispatch-demo",
            "pr_number": 42,
            "head_sha": sha2.as_str(),
            "base_branch": "main",
            "pr_url": "https://github.com/example-org/dispatch-demo/pull/42"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "conflict");
    assert_eq!(
        body["message"],
        "pull request review gate is unavailable or bound to a different ticket"
    );
}

#[test]
fn openapi_spec_documents_all_worker_endpoints_with_worker_bearer_security() {
    let raw = dispatch_server::openapi::render_openapi_json().expect("render openapi");
    let doc: Value = serde_json::from_str(&raw).expect("valid json");
    let paths = doc["paths"].as_object().expect("paths");

    let expected = [
        ("/api/v1/worker/me", "get"),
        ("/api/v1/worker/tasks/{ticket_id}/context", "get"),
        ("/api/v1/worker/tasks/{ticket_id}/progress", "post"),
        ("/api/v1/worker/tasks/{ticket_id}/questions", "post"),
        ("/api/v1/worker/tasks/{ticket_id}/consultations", "post"),
        ("/api/v1/worker/tasks/{ticket_id}/child-tickets", "post"),
        ("/api/v1/worker/tasks/{ticket_id}/artifacts", "post"),
        ("/api/v1/worker/tasks/{ticket_id}/pull-requests", "post"),
    ];
    for (path, method) in expected {
        let op = &paths[path][method];
        assert!(op.is_object(), "missing {method} {path} in OpenAPI spec");
        let security = op["security"].as_array().expect("security array");
        assert!(
            security.iter().any(|s| s.get("worker_bearer").is_some()),
            "{method} {path} must require worker_bearer security"
        );
    }
}

#[tokio::test]
async fn council_round_1_hardening_regression_checks() {
    let h = setup_harness().await;
    let now = Utc::now();

    // 1. Confused-deputy / capability check on child ticket assignment:
    // `worker` cannot assign a child ticket scoped with `push_code` to `peer`, who lacks `push_code`.
    let child_uri = format!("/api/v1/worker/tasks/{}/child-tickets", h.ticket_id);
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &child_uri,
        Some(&h.worker_token),
        Some(json!({
            "title": "Delegate push_code to read-only peer",
            "assigned_agent_id": h.peer_id.as_str(),
            "scope": {
                "repositories": ["example-org/dispatch-demo"],
                "environments": [{"name": "development", "tier": "development"}],
                "actions": ["push_code"]
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "delegation_rejected");

    // 2. Narrowed child scope fails closed when a product-policy-only project lacks a ProjectScope.
    let no_project_scope_project = ProjectId::new("project_no_scope").unwrap();
    let no_project_scope_ticket = TicketId::new("ticket_no_project_scope").unwrap();
    h.backend
        .seed_project(ProjectRecord {
            id: no_project_scope_project.clone(),
            org_id: h.org_id.clone(),
            product_id: h.product_id.clone(),
            title: "Project without ProjectScope".into(),
            description: String::new(),
            status: ProjectStatus::Active,
            usage: ProjectUsage::default(),
            created_at: now,
            updated_at: now,
        })
        .await;
    h.backend
        .seed_ticket(TicketRecord {
            id: no_project_scope_ticket.clone(),
            org_id: h.org_id.clone(),
            product_id: h.product_id.clone(),
            project_id: no_project_scope_project.clone(),
            parent_ticket_id: None,
            assigned_agent_id: Some(h.worker_id.clone()),
            linear_issue_id: None,
            title: "Parent without project_scope".into(),
            description: String::new(),
            workflow: TicketWorkflow::new_with_kind(TicketStage::InProgress, TicketKind::Code)
                .unwrap(),
            created_at: now,
            updated_at: now,
        })
        .await;
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/tasks/{no_project_scope_ticket}/child-tickets"),
        Some(&h.worker_token),
        Some(json!({
            "title": "Narrowed child without persistable project_scope",
            "scope": {
                "repositories": ["example-org/dispatch-demo"],
                "environments": [{"name": "development", "tier": "development"}],
                "actions": ["read_repo"]
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "scope_violation");

    // 3. report_pull_request rejects untrusted `author` field, mismatched `pr_url`, read-only agent,
    //    and unbound (`ticket_id = None`) review gates.
    let pr_uri = format!("/api/v1/worker/tasks/{}/pull-requests", h.ticket_id);
    let sha1 = GitCommitSha::parse("c".repeat(40)).unwrap();
    let (status, _) = send_json(
        &h.app,
        Method::POST,
        &pr_uri,
        Some(&h.worker_token),
        Some(json!({
            "repository": "example-org/dispatch-demo",
            "pr_number": 55,
            "head_sha": sha1.as_str(),
            "base_branch": "main",
            "pr_url": "https://github.com/example-org/dispatch-demo/pull/55",
            "author": "spoofed-reviewer"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let (status, _) = send_json(
        &h.app,
        Method::POST,
        &pr_uri,
        Some(&h.worker_token),
        Some(json!({
            "repository": "example-org/dispatch-demo",
            "pr_number": 55,
            "head_sha": sha1.as_str(),
            "base_branch": "main",
            "pr_url": "https://github.com/other-org/other-repo/pull/999"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // Read-only peer (no OpenPullRequest permission) cannot report PR even on its own ticket.
    let peer_ticket = TicketId::new("ticket_peer_ro").unwrap();
    h.backend
        .seed_ticket(TicketRecord {
            id: peer_ticket.clone(),
            org_id: h.org_id.clone(),
            product_id: h.product_id.clone(),
            project_id: h.project_id.clone(),
            parent_ticket_id: None,
            assigned_agent_id: Some(h.peer_id.clone()),
            linear_issue_id: None,
            title: "Peer read-only ticket".into(),
            description: String::new(),
            workflow: TicketWorkflow::new_with_kind(TicketStage::InProgress, TicketKind::Code)
                .unwrap(),
            created_at: now,
            updated_at: now,
        })
        .await;
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/tasks/{peer_ticket}/pull-requests"),
        Some(&h.peer_token),
        Some(json!({
            "repository": "example-org/dispatch-demo",
            "pr_number": 56,
            "head_sha": sha1.as_str(),
            "base_branch": "main",
            "pr_url": "https://github.com/example-org/dispatch-demo/pull/56"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], "forbidden");

    // Unbound gate (ticket_id = None) fails closed with 409 Conflict.
    let unbound_pr = PullRequestRef::new(
        RepoIdentifier::parse("example-org/dispatch-demo").unwrap(),
        57,
    )
    .unwrap();
    let unbound_gate =
        ReviewGate::new(unbound_pr, "octocat", sha1.clone(), ReviewPolicy::default()).unwrap();
    h.backend
        .seed_review_gate(h.org_id.clone(), None, unbound_gate)
        .await;
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &pr_uri,
        Some(&h.worker_token),
        Some(json!({
            "repository": "example-org/dispatch-demo",
            "pr_number": 57,
            "head_sha": sha1.as_str(),
            "base_branch": "main",
            "pr_url": "https://github.com/example-org/dispatch-demo/pull/57"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "conflict");
    let unbound_conflict_msg = body["message"].as_str().unwrap().to_string();
    assert_eq!(
        unbound_conflict_msg,
        "pull request review gate is unavailable or bound to a different ticket"
    );

    // Cross-org PR gate conflict returns the exact same generic message (no cross-org oracle).
    let cross_org_pr = PullRequestRef::new(
        RepoIdentifier::parse("example-org/dispatch-demo").unwrap(),
        60,
    )
    .unwrap();
    let cross_org_gate = ReviewGate::new(
        cross_org_pr,
        "worker:other_agent",
        sha1.clone(),
        ReviewPolicy::default(),
    )
    .unwrap();
    h.backend
        .seed_review_gate(
            OrgId::new("org_foreign").unwrap(),
            Some(TicketId::new("tkt_foreign").unwrap()),
            cross_org_gate,
        )
        .await;
    let (status, cross_org_body) = send_json(
        &h.app,
        Method::POST,
        &pr_uri,
        Some(&h.worker_token),
        Some(json!({
            "repository": "example-org/dispatch-demo",
            "pr_number": 60,
            "head_sha": sha1.as_str(),
            "base_branch": "main",
            "pr_url": "https://github.com/example-org/dispatch-demo/pull/60"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(cross_org_body["error"], "conflict");
    assert_eq!(cross_org_body["message"], unbound_conflict_msg);

    // 4. Gate with 1 active approval + 1 ChangesRequested reports accurate active_approvals == 1.
    let mixed_pr = PullRequestRef::new(
        RepoIdentifier::parse("example-org/dispatch-demo").unwrap(),
        58,
    )
    .unwrap();
    let mut mixed_gate = ReviewGate::new(
        mixed_pr.clone(),
        "worker:agent_worker",
        sha1.clone(),
        ReviewPolicy::default(),
    )
    .unwrap();
    mixed_gate
        .record_review_for_current_generation(
            ReviewRecord::new(
                ReviewId::new("rev_1").unwrap(),
                mixed_pr.clone(),
                "alice",
                sha1.clone(),
                ReviewVerdict::Approve,
                1,
                "LGTM",
            )
            .unwrap(),
        )
        .unwrap();
    mixed_gate
        .record_review_for_current_generation(
            ReviewRecord::new(
                ReviewId::new("rev_2").unwrap(),
                mixed_pr,
                "bob",
                sha1.clone(),
                ReviewVerdict::RequestChanges,
                2,
                "Fix edge case",
            )
            .unwrap(),
        )
        .unwrap();
    h.backend
        .seed_review_gate(h.org_id.clone(), Some(h.ticket_id.clone()), mixed_gate)
        .await;
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &pr_uri,
        Some(&h.worker_token),
        Some(json!({
            "repository": "example-org/dispatch-demo",
            "pr_number": 58,
            "head_sha": sha1.as_str(),
            "base_branch": "main",
            "pr_url": "https://github.com/example-org/dispatch-demo/pull/58"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["gate_status"], "blocked");
    assert_eq!(body["active_approvals"], 1);

    // 5. Active stop blocks consult_agent and report_pull_request (409 ticket_stopped),
    //    while still permitting progress heartbeats and final artifact uploads.
    h.backend
        .set_ticket_stop(
            h.org_id.clone(),
            h.ticket_id.clone(),
            StopControl::new(StopScope::Ticket, "Stop active").unwrap(),
        )
        .await
        .unwrap();
    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/tasks/{}/consultations", h.ticket_id),
        Some(&h.worker_token),
        Some(json!({
            "target_agent_id": h.peer_id.as_str(),
            "topic": "Blocked consult",
            "prompt": "Should fail while stopped"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "ticket_stopped");

    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &pr_uri,
        Some(&h.worker_token),
        Some(json!({
            "repository": "example-org/dispatch-demo",
            "pr_number": 59,
            "head_sha": sha1.as_str(),
            "base_branch": "main",
            "pr_url": "https://github.com/example-org/dispatch-demo/pull/59"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "ticket_stopped");

    // 6. Paused project sets should_stop = true and stop_scope = "project" in directives.
    h.backend
        .seed_project(ProjectRecord {
            id: no_project_scope_project.clone(),
            org_id: h.org_id.clone(),
            product_id: h.product_id.clone(),
            title: "Paused project".into(),
            description: String::new(),
            status: ProjectStatus::Paused,
            usage: ProjectUsage::default(),
            created_at: now,
            updated_at: now,
        })
        .await;
    let (status, paused_ctx) = send_json(
        &h.app,
        Method::GET,
        &format!("/api/v1/worker/tasks/{no_project_scope_ticket}/context"),
        Some(&h.worker_token),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(paused_ctx["directives"]["should_stop"], true);
    assert_eq!(paused_ctx["directives"]["stop_scope"], "project");
}

#[tokio::test]
async fn council_round_2_hardening_regression_checks() {
    use dispatch_server::worker::{WorkerBackend, WorkerError};

    let h = setup_harness().await;
    let now = Utc::now();
    let sha1 = GitCommitSha::parse("d".repeat(40)).unwrap();

    // 1. PR URLs with query strings or fragments are rejected; trailing slash is canonicalized.
    let pr_uri = format!("/api/v1/worker/tasks/{}/pull-requests", h.ticket_id);
    for bad_url in [
        "https://github.com/example-org/dispatch-demo/pull/61?next=https://evil.example",
        "https://github.com/example-org/dispatch-demo/pull/61#discussion_r1",
        "https://github.com/example-org/dispatch-demo/pull/61?",
        "https://github.com/example-org/dispatch-demo/pull/61#",
    ] {
        let (status, _) = send_json(
            &h.app,
            Method::POST,
            &pr_uri,
            Some(&h.worker_token),
            Some(json!({
                "repository": "example-org/dispatch-demo",
                "pr_number": 61,
                "head_sha": sha1.as_str(),
                "base_branch": "main",
                "pr_url": bad_url
            })),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "expected 400 for non-canonical pr_url: {bad_url}"
        );
    }

    let (status, pr_body) = send_json(
        &h.app,
        Method::POST,
        &pr_uri,
        Some(&h.worker_token),
        Some(json!({
            "repository": "example-org/dispatch-demo",
            "pr_number": 61,
            "head_sha": sha1.as_str(),
            "base_branch": "main",
            "pr_url": "https://github.com/example-org/dispatch-demo/pull/61/"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        pr_body["pr_url"],
        "https://github.com/example-org/dispatch-demo/pull/61"
    );

    // 2. Stale parent_subtask_scope_to_materialize against a narrowed ProjectScope fails closed
    //    inside InMemoryWorkerBackend::create_child_ticket without persisting child or parent rows.
    let stale_project_id = ProjectId::new("project_stale_scope").unwrap();
    let stale_parent_id = TicketId::new("tkt_stale_parent").unwrap();
    let stale_child_id = TicketId::new("tkt_stale_child").unwrap();
    let repo = RepoIdentifier::parse("example-org/dispatch-demo").unwrap();
    let wide_scope = PolicyScope::new(
        [repo.clone()],
        [TargetEnvironment::development()],
        [
            ActionType::ReadRepo,
            ActionType::PushCode,
            ActionType::OpenPullRequest,
        ],
    )
    .unwrap();
    let narrow_scope = PolicyScope::new(
        [repo.clone()],
        [TargetEnvironment::development()],
        [ActionType::ReadRepo],
    )
    .unwrap();

    let product_policy = h
        .backend
        .get_product_policy(&h.org_id, &h.product_id)
        .await
        .unwrap()
        .unwrap();
    let old_project_scope = ProjectScope::derive(
        stale_project_id.clone(),
        &product_policy,
        wide_scope.clone(),
    )
    .unwrap();
    let narrowed_project_scope = ProjectScope::derive(
        stale_project_id.clone(),
        &product_policy,
        narrow_scope.clone(),
    )
    .unwrap();
    let stale_parent_scope =
        SubtaskScope::derive(stale_parent_id.clone(), &old_project_scope, wide_scope).unwrap();
    let child_scope = stale_parent_scope
        .narrow_child(stale_child_id.clone(), narrow_scope)
        .unwrap();

    // Seed the narrowed ProjectScope as authoritative before attempting to materialize stale parent.
    h.backend.seed_project_scope(narrowed_project_scope).await;
    let stale_child = TicketRecord {
        id: stale_child_id.clone(),
        org_id: h.org_id.clone(),
        product_id: h.product_id.clone(),
        project_id: stale_project_id.clone(),
        parent_ticket_id: Some(stale_parent_id.clone()),
        assigned_agent_id: Some(h.worker_id.clone()),
        linear_issue_id: None,
        title: "Stale child".into(),
        description: String::new(),
        workflow: TicketWorkflow::new_with_kind(TicketStage::Backlog, TicketKind::Code).unwrap(),
        created_at: now,
        updated_at: now,
    };
    let err = h
        .backend
        .create_child_ticket(&stale_child, Some(&stale_parent_scope), Some(&child_scope))
        .await
        .expect_err("stale parent scope wider than authoritative project scope must fail closed");
    assert!(matches!(err, WorkerError::ScopeViolation(_)));
    assert!(
        h.backend
            .get_ticket(&h.org_id, &stale_child_id)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        h.backend
            .get_subtask_scope(&h.org_id, &stale_parent_id)
            .await
            .unwrap()
            .is_none()
    );

    // 3. ProjectGuardrailStatus::Exceeded blocks consult_agent, create_child_ticket, and
    //    report_pull_request with 409 ticket_stopped even when project.status == Active.
    let exceeded_project = ProjectId::new("project_exceeded").unwrap();
    let exceeded_ticket = TicketId::new("tkt_exceeded").unwrap();
    h.backend
        .seed_project(ProjectRecord {
            id: exceeded_project.clone(),
            org_id: h.org_id.clone(),
            product_id: h.product_id.clone(),
            title: "Exceeded project".into(),
            description: String::new(),
            status: ProjectStatus::Active,
            usage: ProjectUsage {
                active_secs: product_policy.project_guardrails.max_active_secs(),
                attempts: 0,
                review_rounds: 0,
            },
            created_at: now,
            updated_at: now,
        })
        .await;
    h.backend
        .seed_ticket(TicketRecord {
            id: exceeded_ticket.clone(),
            org_id: h.org_id.clone(),
            product_id: h.product_id.clone(),
            project_id: exceeded_project.clone(),
            parent_ticket_id: None,
            assigned_agent_id: Some(h.worker_id.clone()),
            linear_issue_id: None,
            title: "Exceeded project ticket".into(),
            description: String::new(),
            workflow: TicketWorkflow::new_with_kind(TicketStage::InProgress, TicketKind::Code)
                .unwrap(),
            created_at: now,
            updated_at: now,
        })
        .await;

    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/tasks/{exceeded_ticket}/child-tickets"),
        Some(&h.worker_token),
        Some(json!({ "title": "Blocked by project guardrail" })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "ticket_stopped");

    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/tasks/{exceeded_ticket}/consultations"),
        Some(&h.worker_token),
        Some(json!({
            "target_agent_id": h.peer_id.as_str(),
            "topic": "Blocked by project guardrail",
            "prompt": "Should fail closed"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "ticket_stopped");

    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/tasks/{exceeded_ticket}/pull-requests"),
        Some(&h.worker_token),
        Some(json!({
            "repository": "example-org/dispatch-demo",
            "pr_number": 62,
            "head_sha": sha1.as_str(),
            "base_branch": "main",
            "pr_url": "https://github.com/example-org/dispatch-demo/pull/62"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "ticket_stopped");

    // 4. Execution HardCeilingReached blocks mutating endpoints with 409 ticket_stopped.
    let hard_exec_project = ProjectId::new("project_hard_ceiling").unwrap();
    let hard_exec_ticket = TicketId::new("tkt_hard_ceiling").unwrap();
    let hard_exec_id = ExecutionId::new("exe_hard_ceiling").unwrap();
    h.backend
        .seed_project(ProjectRecord {
            id: hard_exec_project.clone(),
            org_id: h.org_id.clone(),
            product_id: h.product_id.clone(),
            title: "Active project with hard-ceiling run".into(),
            description: String::new(),
            status: ProjectStatus::Active,
            usage: ProjectUsage::default(),
            created_at: now,
            updated_at: now,
        })
        .await;
    h.backend
        .seed_ticket(TicketRecord {
            id: hard_exec_ticket.clone(),
            org_id: h.org_id.clone(),
            product_id: h.product_id.clone(),
            project_id: hard_exec_project.clone(),
            parent_ticket_id: None,
            assigned_agent_id: Some(h.worker_id.clone()),
            linear_issue_id: None,
            title: "Hard ceiling ticket".into(),
            description: String::new(),
            workflow: TicketWorkflow::new_with_kind(TicketStage::InProgress, TicketKind::Code)
                .unwrap(),
            created_at: now,
            updated_at: now,
        })
        .await;
    let hard_exec = ExecutionRecord::from_persisted(
        hard_exec_id,
        h.org_id.clone(),
        hard_exec_project,
        hard_exec_ticket.clone(),
        vec![],
        h.worker_id.clone(),
        None,
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    h.backend
        .seed_execution(
            hard_exec,
            now - chrono::Duration::seconds(
                product_policy.execution_guardrails.hard_ceiling_secs() + 60,
            ),
        )
        .await;

    let (status, body) = send_json(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/tasks/{hard_exec_ticket}/child-tickets"),
        Some(&h.worker_token),
        Some(json!({ "title": "Blocked by execution hard ceiling" })),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(body["error"], "ticket_stopped");

    // 5. InMemoryWorkerBackend honors persisted per-project guardrail overrides (parity with Postgres).
    let tight_project_id = ProjectId::new("project_inmem_override").unwrap();
    let tight_ticket_id = TicketId::new("tkt_inmem_override").unwrap();
    h.backend
        .seed_project(ProjectRecord {
            id: tight_project_id.clone(),
            org_id: h.org_id.clone(),
            product_id: h.product_id.clone(),
            title: "Project with narrowed in-memory guardrails".into(),
            description: String::new(),
            status: ProjectStatus::Active,
            usage: ProjectUsage {
                active_secs: 1800,
                attempts: 4,
                review_rounds: 1,
            },
            created_at: now,
            updated_at: now,
        })
        .await;
    h.backend
        .seed_project_guardrails(
            h.org_id.clone(),
            tight_project_id.clone(),
            dispatch_core::ProjectGuardrails::new(3600, 3, 2).unwrap(),
        )
        .await;
    h.backend
        .seed_ticket(TicketRecord {
            id: tight_ticket_id.clone(),
            org_id: h.org_id.clone(),
            product_id: h.product_id.clone(),
            project_id: tight_project_id,
            parent_ticket_id: None,
            assigned_agent_id: Some(h.worker_id.clone()),
            linear_issue_id: None,
            title: "Tight guardrail ticket".into(),
            description: String::new(),
            workflow: TicketWorkflow::new_with_kind(TicketStage::InProgress, TicketKind::Code)
                .unwrap(),
            created_at: now,
            updated_at: now,
        })
        .await;
    let (status, ctx_body) = send_json(
        &h.app,
        Method::GET,
        &format!("/api/v1/worker/tasks/{tight_ticket_id}/context"),
        Some(&h.worker_token),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(ctx_body["project_guardrails"]["max_attempts"], 3);
    assert_eq!(ctx_body["directives"]["should_stop"], true);
}
