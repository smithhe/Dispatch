//! End-to-end integration tests for Structured Agent-to-Agent Communication & Async Multi-Agent
//! Rooms: org hierarchy (`teams.lead_agent_id`, `agents.reports_to`), fail-closed communication
//! topology, Lead-brokered invites, strict `PlanReadOnly` turn runner, ephemeral MCP tokens,
//! 20-turn auto-pause + Continue (+10), max-2 mentions, escalation -> Decision Inbox, and parent
//! `/chat` jump-link telemetry.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::Router;
use axum::body::{Body, to_bytes};
use axum::http::{Method, Request, StatusCode, header};
use chrono::{Duration as ChronoDuration, Utc};
use dispatch_core::{
    Agent, AgentId, AgentStatus, ChatAutonomyMode, ChatScopeKind, ChatSessionId, ChatTurnId,
    DEFAULT_COMMS_ROOM_TURN_LIMIT, MAX_ACTIVE_COMMS_ROOMS_PER_AGENT, OrgId, Organization,
    PolicyScope, ProductId, ProductPolicy, RepoIdentifier, RoomId, RoomTurnId, RuntimeKind,
    ServerConfig, TargetEnvironment, Team, TeamId,
};
use dispatch_server::auth::crypto::{
    NATIVE_OWNER_TOKEN_PREFIX, WEB_SESSION_TOKEN_PREFIX, hash_csrf_token, hash_native_owner_token,
    hash_web_session_token,
};
use dispatch_server::auth::{
    AuthPolicy, AuthService, CSRF_HEADER_NAME, InMemorySessionStore, InMemoryWorkerTokenStore,
    OwnerSession, SESSION_COOKIE_NAME, SessionKind, SessionStore, system_clock,
};
use dispatch_server::owner::InMemoryOwnerBackend;
use dispatch_server::runtime::{
    ChatProviderError, ChatProviderTurnOutput, ChatProviderTurnRequest, ChatTurnEvent,
    HarnessCapabilities, HarnessProvider, HarnessProviderDescriptor,
};
use dispatch_server::{AppState, build_router};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tower::ServiceExt;

const WEB_ORIGIN: &str = "http://localhost:5173";

struct RecordingCommsHarness {
    recorded_requests: Arc<Mutex<Vec<ChatProviderTurnRequest>>>,
    reply_text: String,
}

impl RecordingCommsHarness {
    fn new(reply_text: impl Into<String>) -> (Self, Arc<Mutex<Vec<ChatProviderTurnRequest>>>) {
        let recorded = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                recorded_requests: Arc::clone(&recorded),
                reply_text: reply_text.into(),
            },
            recorded,
        )
    }
}

#[async_trait]
impl HarnessProvider for RecordingCommsHarness {
    fn runtime_kind(&self) -> RuntimeKind {
        RuntimeKind::Codex
    }

    fn descriptor(&self) -> HarnessProviderDescriptor {
        HarnessProviderDescriptor {
            runtime_kind: RuntimeKind::Codex,
            provider_id: "codex-recording-mock".to_string(),
            display_name: "Codex Recording Mock".to_string(),
            configured: true,
            models: vec!["gpt-5.3-codex".to_string()],
            capabilities: HarnessCapabilities {
                supports_streaming: true,
                supports_session_resume: false,
                supports_mcp: true,
                supports_steer: false,
                supports_interrupt: true,
                supports_worktree_edits: false,
            },
        }
    }

    async fn run_turn(
        &self,
        req: ChatProviderTurnRequest,
        events: mpsc::Sender<ChatTurnEvent>,
    ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
        let agent_name = req.agent_name.clone();
        self.recorded_requests.lock().unwrap().push(req);
        let _ = events
            .send(ChatTurnEvent::DeltaText {
                delta: format!("{agent_name}: {}", self.reply_text),
            })
            .await;
        Ok(ChatProviderTurnOutput {
            new_handle: None,
            final_text: Some(format!("{agent_name}: {}", self.reply_text)),
            model: Some("gpt-5.3-codex".to_string()),
            interrupted: false,
        })
    }

    async fn interrupt_turn(
        &self,
        _session_id: &ChatSessionId,
        _turn_id: &ChatTurnId,
        _reason: &str,
    ) -> Result<(), ChatProviderError> {
        Ok(())
    }

    async fn steer_turn(
        &self,
        _session_id: &ChatSessionId,
        _turn_id: &ChatTurnId,
        _instruction: &str,
    ) -> Result<(), ChatProviderError> {
        Err(ChatProviderError::UnsupportedCapability("steer"))
    }
}

struct CommsTestHarness {
    app: Router,
    state: AppState,
    recorded_turns: Arc<Mutex<Vec<ChatProviderTurnRequest>>>,
    org_id: OrgId,
    team_a: TeamId,
    team_b: TeamId,
    vp_id: AgentId,
    lead_a_id: AgentId,
    ic_a1_id: AgentId,
    ic_a2_id: AgentId,
    lead_b_id: AgentId,
    ic_b1_id: AgentId,
    paused_b_id: AgentId,
    owner_bearer: String,
    web_cookie: String,
    csrf_token: String,
    tokens: HashMap<AgentId, String>,
}

async fn setup_comms_harness() -> CommsTestHarness {
    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env.insert("DISPATCH_WEB_ORIGIN".into(), WEB_ORIGIN.into());
    let config = Arc::new(ServerConfig::from_map(&env).expect("valid config"));

    let session_store = Arc::new(InMemorySessionStore::new());
    let worker_store = Arc::new(InMemoryWorkerTokenStore::new());
    let now = Utc::now();

    let owner_bearer = format!("{NATIVE_OWNER_TOKEN_PREFIX}comms_owner_token_001");
    session_store
        .create(OwnerSession::new(
            "sess_comms_native".into(),
            hash_native_owner_token(&owner_bearer),
            SessionKind::NativeBearer,
            "owner-comms-1".into(),
            Some("owner@example.com".into()),
            Some("Workspace Owner".into()),
            None,
            now,
            now + ChronoDuration::hours(8),
        ))
        .await
        .unwrap();

    let web_cookie = format!("{WEB_SESSION_TOKEN_PREFIX}comms_web_cookie_001");
    let csrf_token = "comms_csrf_secret_001".to_string();
    session_store
        .create(OwnerSession::new(
            "sess_comms_web".into(),
            hash_web_session_token(&web_cookie),
            SessionKind::WebCookie,
            "owner-comms-1".into(),
            Some("owner@example.com".into()),
            Some("Workspace Owner".into()),
            Some(hash_csrf_token(&csrf_token)),
            now,
            now + ChronoDuration::hours(8),
        ))
        .await
        .unwrap();

    let auth = AuthService::new(
        Arc::clone(&config),
        session_store,
        worker_store,
        AuthPolicy::default(),
        system_clock(),
    );

    let backend = Arc::new(InMemoryOwnerBackend::new());
    let org_id = OrgId::new("org_comms").unwrap();
    let team_exec = TeamId::new("team_exec").unwrap();
    let team_a = TeamId::new("team_alpha").unwrap();
    let team_b = TeamId::new("team_beta").unwrap();
    let product_id = ProductId::new("prod_core").unwrap();

    backend
        .seed_organization(Organization::new(org_id.clone(), "Comms Org", "comms-org").unwrap())
        .await
        .unwrap();
    backend
        .seed_team(Team::new(team_exec.clone(), org_id.clone(), "Executive", "EXEC").unwrap())
        .await
        .unwrap();
    backend
        .seed_team(Team::new(team_a.clone(), org_id.clone(), "Alpha", "ALP").unwrap())
        .await
        .unwrap();
    backend
        .seed_team(Team::new(team_b.clone(), org_id.clone(), "Beta", "BET").unwrap())
        .await
        .unwrap();

    let scope = PolicyScope::new(
        [RepoIdentifier::parse("example-org/core").unwrap()],
        [TargetEnvironment::development()],
        [dispatch_core::ActionType::ReadRepo],
    )
    .unwrap();
    backend
        .seed_product_policy(ProductPolicy::new(org_id.clone(), product_id, scope))
        .await;

    let vp_id = AgentId::new("agent_vp").unwrap();
    let lead_a_id = AgentId::new("agent_lead_a").unwrap();
    let ic_a1_id = AgentId::new("agent_ic_a1").unwrap();
    let ic_a2_id = AgentId::new("agent_ic_a2").unwrap();
    let lead_b_id = AgentId::new("agent_lead_b").unwrap();
    let ic_b1_id = AgentId::new("agent_ic_b1").unwrap();
    let paused_b_id = AgentId::new("agent_paused_b").unwrap();

    // Give agents high personal chat autonomy (`FullAccess` / `AutoEdit`) so tests prove rooms
    // ALWAYS clamp execution down to `PlanReadOnly`.
    backend
        .seed_agent(
            Agent::new(
                vp_id.clone(),
                org_id.clone(),
                team_exec.clone(),
                "VP Engineering",
                "vp",
                RuntimeKind::Codex,
            )
            .unwrap()
            .with_chat_autonomy_mode(ChatAutonomyMode::FullAccess),
        )
        .await
        .unwrap();
    backend
        .seed_agent(
            Agent::new(
                lead_a_id.clone(),
                org_id.clone(),
                team_a.clone(),
                "Lead Alpha",
                "lead",
                RuntimeKind::Codex,
            )
            .unwrap()
            .with_manager(vp_id.clone())
            .unwrap()
            .with_chat_autonomy_mode(ChatAutonomyMode::AutoEdit),
        )
        .await
        .unwrap();
    backend
        .seed_agent(
            Agent::new(
                ic_a1_id.clone(),
                org_id.clone(),
                team_a.clone(),
                "IC Alpha 1",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap()
            .with_manager(lead_a_id.clone())
            .unwrap()
            .with_chat_autonomy_mode(ChatAutonomyMode::FullAccess),
        )
        .await
        .unwrap();
    backend
        .seed_agent(
            Agent::new(
                ic_a2_id.clone(),
                org_id.clone(),
                team_a.clone(),
                "IC Alpha 2",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap()
            .with_manager(lead_a_id.clone())
            .unwrap(),
        )
        .await
        .unwrap();
    backend
        .seed_agent(
            Agent::new(
                lead_b_id.clone(),
                org_id.clone(),
                team_b.clone(),
                "Lead Beta",
                "lead",
                RuntimeKind::Codex,
            )
            .unwrap()
            .with_manager(vp_id.clone())
            .unwrap()
            .with_chat_autonomy_mode(ChatAutonomyMode::FullAccess),
        )
        .await
        .unwrap();
    backend
        .seed_agent(
            Agent::new(
                ic_b1_id.clone(),
                org_id.clone(),
                team_b.clone(),
                "IC Beta 1",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap()
            .with_manager(lead_b_id.clone())
            .unwrap(),
        )
        .await
        .unwrap();
    backend
        .seed_agent(
            Agent::new(
                paused_b_id.clone(),
                org_id.clone(),
                team_b.clone(),
                "Paused Beta",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap()
            .with_manager(lead_b_id.clone())
            .unwrap()
            .with_status(AgentStatus::Paused),
        )
        .await
        .unwrap();

    let (provider, recorded_turns) = RecordingCommsHarness::new("Acknowledged and coordinated.");
    let state = AppState::with_auth(config, auth.clone())
        .with_owner_backend(backend)
        .with_chat_provider(Arc::new(provider));

    let mut tokens = HashMap::new();
    for aid in [
        &vp_id,
        &lead_a_id,
        &ic_a1_id,
        &ic_a2_id,
        &lead_b_id,
        &ic_b1_id,
        &paused_b_id,
    ] {
        let issued = state
            .auth
            .issue_worker_token(org_id.clone(), aid.clone(), Some("test".into()), None)
            .await
            .unwrap();
        tokens.insert(aid.clone(), issued.bearer_token.expose().to_string());
    }

    let app = build_router(state.clone()).expect("build router");
    CommsTestHarness {
        app,
        state,
        recorded_turns,
        org_id,
        team_a,
        team_b,
        vp_id,
        lead_a_id,
        ic_a1_id,
        ic_a2_id,
        lead_b_id,
        ic_b1_id,
        paused_b_id,
        owner_bearer,
        web_cookie,
        csrf_token,
        tokens,
    }
}

async fn json_request(
    app: &Router,
    method: Method,
    uri: &str,
    bearer: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {bearer}"));
    let body_bytes = match body {
        Some(val) => {
            builder = builder.header(header::CONTENT_TYPE, "application/json");
            serde_json::to_vec(&val).unwrap()
        }
        None => Vec::new(),
    };
    let req = builder.body(Body::from(body_bytes)).unwrap();
    let resp = app.clone().oneshot(req).await.unwrap();
    let status = resp.status();
    let bytes = to_bytes(resp.into_body(), 4 * 1024 * 1024).await.unwrap();
    let parsed = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
    };
    (status, parsed)
}

async fn wait_until_turns_settled(h: &CommsTestHarness, room_id: &RoomId) -> Value {
    for _ in 0..80 {
        let (st, detail) = json_request(
            &h.app,
            Method::GET,
            &format!("/api/v1/comms/rooms/{room_id}"),
            &h.owner_bearer,
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        let active = detail["room"]["active_turn_count"].as_u64().unwrap_or(0);
        if active == 0 {
            return detail;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    panic!("room turns did not settle in time");
}

#[tokio::test]
async fn org_hierarchy_team_lead_and_reports_to_validation_and_csrf() {
    let h = setup_comms_harness().await;

    // Cookie-authenticated PATCH without CSRF header is rejected.
    let no_csrf_req = Request::builder()
        .method(Method::PATCH)
        .uri(format!("/api/v1/teams/{}", h.team_a))
        .header(
            header::COOKIE,
            format!("{SESSION_COOKIE_NAME}={}", h.web_cookie),
        )
        .header(header::ORIGIN, WEB_ORIGIN)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            serde_json::to_vec(&json!({ "lead_agent_id": h.lead_a_id })).unwrap(),
        ))
        .unwrap();
    let resp = h.app.clone().oneshot(no_csrf_req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);

    // Cookie-authenticated PATCH with valid CSRF header succeeds.
    let csrf_req = Request::builder()
        .method(Method::PATCH)
        .uri(format!("/api/v1/teams/{}", h.team_a))
        .header(
            header::COOKIE,
            format!("{SESSION_COOKIE_NAME}={}", h.web_cookie),
        )
        .header(header::ORIGIN, WEB_ORIGIN)
        .header(CSRF_HEADER_NAME, &h.csrf_token)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Body::from(
            serde_json::to_vec(&json!({ "lead_agent_id": h.lead_a_id })).unwrap(),
        ))
        .unwrap();
    let resp = h.app.clone().oneshot(csrf_req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::OK);
    let team_body: Value =
        serde_json::from_slice(&to_bytes(resp.into_body(), 1024 * 1024).await.unwrap()).unwrap();
    assert_eq!(team_body["lead_agent_id"], h.lead_a_id.as_str());

    // Cross-team lead assignment is rejected.
    let (st, _) = json_request(
        &h.app,
        Method::PATCH,
        &format!("/api/v1/teams/{}", h.team_b),
        &h.owner_bearer,
        Some(json!({ "lead_agent_id": h.lead_a_id })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // Paused agent lead assignment is rejected.
    let (st, _) = json_request(
        &h.app,
        Method::PATCH,
        &format!("/api/v1/teams/{}", h.team_b),
        &h.owner_bearer,
        Some(json!({ "lead_agent_id": h.paused_b_id })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // Self-reporting and reporting cycles via PATCH /api/v1/agents/{agent_id} are rejected.
    let (st, _) = json_request(
        &h.app,
        Method::PATCH,
        &format!("/api/v1/agents/{}", h.vp_id),
        &h.owner_bearer,
        Some(json!({ "reports_to": h.vp_id })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    let (st, _) = json_request(
        &h.app,
        Method::PATCH,
        &format!("/api/v1/agents/{}", h.vp_id),
        &h.owner_bearer,
        Some(json!({ "reports_to": h.ic_a1_id })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // GET /api/v1/agents exposes `lead_agent_id` on teams and `reports_to` on agents.
    let (st, roster_resp) =
        json_request(&h.app, Method::GET, "/api/v1/agents", &h.owner_bearer, None).await;
    assert_eq!(st, StatusCode::OK);
    let team_alpha = roster_resp["teams"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["id"] == h.team_a.as_str())
        .unwrap();
    assert_eq!(team_alpha["lead_agent_id"], h.lead_a_id.as_str());
    let ic_a1 = roster_resp["agents"]
        .as_array()
        .unwrap()
        .iter()
        .find(|a| a["id"] == h.ic_a1_id.as_str())
        .unwrap();
    assert_eq!(ic_a1["reports_to"], h.lead_a_id.as_str());
}

#[tokio::test]
async fn topology_lead_brokered_invites_readonly_runner_and_parent_chat_link_chip() {
    let h = setup_comms_harness().await;

    // Assign Team A and Team B leads.
    for (tid, lid) in [(&h.team_a, &h.lead_a_id), (&h.team_b, &h.lead_b_id)] {
        let (st, _) = json_request(
            &h.app,
            Method::PATCH,
            &format!("/api/v1/teams/{tid}"),
            &h.owner_bearer,
            Some(json!({ "lead_agent_id": lid })),
        )
        .await;
        assert_eq!(st, StatusCode::OK);
    }

    // 1. Reachable agents: IC A1 only sees Alpha teammates (never Lead B or IC B1).
    let (st, ic_reach) = json_request(
        &h.app,
        Method::GET,
        "/api/v1/worker/comms/reachable-agents",
        &h.tokens[&h.ic_a1_id],
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(ic_reach["can_open_cross_team_room"], false);
    let ic_ids: Vec<&str> = ic_reach["contacts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|c| c["agent_id"].as_str().unwrap())
        .collect();
    assert!(ic_ids.contains(&h.lead_a_id.as_str()));
    assert!(ic_ids.contains(&h.ic_a2_id.as_str()));
    assert!(!ic_ids.contains(&h.lead_b_id.as_str()));
    assert!(!ic_ids.contains(&h.ic_b1_id.as_str()));

    // 2. IC A1 CANNOT open a cross-team room with Lead B.
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &h.tokens[&h.ic_a1_id],
        Some(json!({
            "title": "Unauthorized Cross-Team",
            "participant_agent_ids": [h.lead_b_id],
            "initial_message": "Hey Lead B",
            "mentioned_agent_ids": [h.lead_b_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 3. Create a personal `/chat` session for Lead A so opening a room emits a jump link chip.
    let (st, chat_resp) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/chat/sessions",
        &h.owner_bearer,
        Some(json!({
            "agent_id": h.lead_a_id,
            "scope_kind": ChatScopeKind::Workspace,
            "title": "Lead A Personal Chat"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let parent_chat_id = chat_resp["session"]["id"].as_str().unwrap().to_string();

    // Lead A opens cross-team room with Lead B + own IC A1, mentioning Lead B!
    let (st, open_resp) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "title": "API Contract Sync",
            "topic": "Coordinate pagination contract between Alpha and Beta",
            "participant_agent_ids": [h.lead_b_id, h.ic_a1_id],
            "initial_message": "Can Beta confirm cursor stability?",
            "mentioned_agent_ids": [h.lead_b_id],
            "parent_chat_session_id": parent_chat_id
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(open_resp["room"]["kind"], "cross_team");
    assert_eq!(
        open_resp["room"]["turn_limit"],
        DEFAULT_COMMS_ROOM_TURN_LIMIT
    );
    assert_eq!(open_resp["parent_chat_linked"], true);
    let room_id = RoomId::new(open_resp["room"]["id"].as_str().unwrap()).unwrap();

    // Verify parent `/chat` session received a durable `comms_room_opened` event.
    let (st, chat_events) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/chat/sessions/{parent_chat_id}/events"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        chat_events["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["event_type"] == "comms_room_opened"
                && e["payload"]["room_id"] == room_id.as_str()),
        "parent chat session must record comms_room_opened jump-link event"
    );

    // Wait for Lead B's async `@mention` turn to finish and verify strict `PlanReadOnly`!
    let detail = wait_until_turns_settled(&h, &room_id).await;
    assert_eq!(detail["room"]["turn_count"], 1);
    assert_eq!(detail["messages"].as_array().unwrap().len(), 2);
    assert_eq!(
        detail["messages"][1]["sender_agent_id"],
        h.lead_b_id.as_str()
    );
    {
        let recorded = h.recorded_turns.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert_eq!(
            recorded[0].effective_autonomy,
            ChatAutonomyMode::PlanReadOnly,
            "room turns MUST ALWAYS execute in strict PlanReadOnly mode even for FullAccess agents"
        );
        assert!(recorded[0].working_directory.is_none());
        assert!(recorded[0].mcp_bridge.is_some());
        assert!(
            recorded[0]
                .workspace_context
                .contains("strictly READ-ONLY discussion")
        );
    }

    // Verify the ephemeral per-turn worker token was revoked after turn completion.
    let lead_b_tokens = h
        .state
        .auth
        .list_worker_tokens_for_agent(&h.org_id, &h.lead_b_id)
        .await
        .unwrap();
    let ephemeral_tokens: Vec<_> = lead_b_tokens
        .iter()
        .filter(|t| t.label.as_deref().is_some_and(|l| l.starts_with("comms:")))
        .collect();
    assert_eq!(ephemeral_tokens.len(), 1);
    assert!(
        ephemeral_tokens[0].revoked_at.is_some(),
        "ephemeral comms worker token must be auto-revoked when turn finishes"
    );

    // 4. Lead-brokered invite rules:
    //    - Lead A CANNOT invite IC B1 (out of Lead A's team/subtree).
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/invite"),
        &h.tokens[&h.lead_a_id],
        Some(json!({ "agent_id": h.ic_b1_id })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    //    - IC A1 CANNOT invite IC A2 (IC is not a Team Lead or Executive).
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/invite"),
        &h.tokens[&h.ic_a1_id],
        Some(json!({ "agent_id": h.ic_a2_id })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    //    - Lead B CAN invite IC B1 (own team).
    let (st, invited) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/invite"),
        &h.tokens[&h.lead_b_id],
        Some(json!({ "agent_id": h.ic_b1_id })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(invited["agent_id"], h.ic_b1_id.as_str());
    assert_eq!(invited["invited_by_agent_id"], h.lead_b_id.as_str());

    // 5. Max 2 mentions enforced (>2 rejected with 400).
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/messages"),
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "content": "Trying to ping 3 agents",
            "mentioned_agent_ids": [h.lead_b_id, h.ic_a1_id, h.ic_b1_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn turn_limit_auto_pauses_and_continue_extends_by_ten_and_resumes_queued_turn() {
    let h = setup_comms_harness().await;

    // Owner creates a room with explicit `turn_limit = 2` and mentions 2 agents initially.
    let (st, created) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        Some(json!({
            "title": "Bounded Budget Sync",
            "topic": "Verify auto-pause at turn limit",
            "participant_agent_ids": [h.lead_a_id, h.ic_a1_id],
            "initial_message": "Both weigh in briefly.",
            "mentioned_agent_ids": [h.lead_a_id, h.ic_a1_id],
            "turn_limit": 2
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();

    // Wait for turns 1 and 2 to complete.
    let detail = wait_until_turns_settled(&h, &room_id).await;
    assert_eq!(detail["room"]["turn_count"], 2);
    assert_eq!(detail["room"]["turn_limit"], 2);
    assert_eq!(detail["room"]["status"], "active");

    // Posting another message with an `@mention` now enqueues the turn and the room worker
    // atomically auto-pauses when claiming past `turn_count == turn_limit`!
    let (st, posted) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/messages"),
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "content": "One more follow-up check",
            "mentioned_agent_ids": [h.ic_a1_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(posted["enqueued_turns"].as_array().unwrap().len(), 1);
    assert_eq!(posted["enqueued_turns"][0]["status"], "queued");

    let mut paused_detail = None;
    for _ in 0..100 {
        let (st, body) = json_request(
            &h.app,
            Method::GET,
            &format!("/api/v1/comms/rooms/{room_id}"),
            &h.owner_bearer,
            None,
        )
        .await;
        assert_eq!(st, StatusCode::OK);
        if body["room"]["status"] == "paused" {
            paused_detail = Some(body);
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let paused_detail = paused_detail.expect("room worker must auto-pause at turn limit");
    assert!(
        paused_detail["room"]["pause_reason"]
            .as_str()
            .unwrap()
            .contains("Turn limit reached (2 turns). Continue (+10 turns) or Close.")
    );

    // Owner clicks Continue -> extends `turn_limit` by +10 (2 -> 12), sets active, and runs queued turn!
    let (st, continued) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/continue"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(continued["room"]["status"], "active");
    assert_eq!(continued["room"]["turn_limit"], 12);

    let after = wait_until_turns_settled(&h, &room_id).await;
    assert_eq!(after["room"]["turn_count"], 3);
    assert_eq!(after["room"]["turn_limit"], 12);
    assert_eq!(after["room"]["status"], "active");
}

#[tokio::test]
async fn escalate_creates_decision_inbox_card_and_owner_chime_in_resumes_room() {
    let h = setup_comms_harness().await;

    let (st, created) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        Some(json!({
            "title": "Architecture Decision Room",
            "participant_agent_ids": [h.lead_a_id, h.ic_a1_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();

    // Agent escalates to owner -> room becomes `needs_owner_input` with linked Decision Inbox card.
    let (st, esc) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/escalate"),
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "reason": "Need human sign-off on API versioning strategy",
            "question": "Should we expose v2 or extend v1?",
            "options": ["Extend v1", "Introduce v2"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(esc["room"]["status"], "needs_owner_input");
    let card_id = esc["escalation_card_id"]
        .as_str()
        .expect("escalation should create Decision Inbox card");

    // Verify Decision Inbox surfaces the card with `comms_room_id` linking to the room!
    let (st, inbox) =
        json_request(&h.app, Method::GET, "/api/v1/inbox", &h.owner_bearer, None).await;
    assert_eq!(st, StatusCode::OK);
    let card = inbox["cards"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"] == card_id)
        .expect("escalation card must appear in /api/v1/inbox");
    assert_eq!(card["comms_room_id"], room_id.as_str());

    // Agent cannot post while waiting for owner input.
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/messages"),
        &h.tokens[&h.lead_a_id],
        Some(json!({ "content": "Still blocked" })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    // Owner chimes in -> automatically resumes room and triggers mentioned agent turn!
    let (st, chime) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/messages"),
        &h.owner_bearer,
        Some(json!({
            "content": "Extend v1 cleanly with additive fields.",
            "mentioned_agent_ids": [h.lead_a_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(chime["room"]["status"], "active");

    let settled = wait_until_turns_settled(&h, &room_id).await;
    assert_eq!(settled["room"]["turn_count"], 1);

    // Owner closes room -> subsequent posts return 409 Conflict.
    let (st, closed) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/close"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(closed["room"]["status"], "closed");

    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/messages"),
        &h.owner_bearer,
        Some(json!({ "content": "After close" })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);
}

#[tokio::test]
async fn room_scoped_worker_token_enforces_room_boundary_blocks_open_room_and_enforces_active_cap()
{
    let h = setup_comms_harness().await;

    // Create two rooms with Lead A and IC A1.
    let (st, r1) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        Some(json!({
            "title": "Room One",
            "participant_agent_ids": [h.lead_a_id, h.ic_a1_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_1 = RoomId::new(r1["room"]["id"].as_str().unwrap()).unwrap();

    let (st, r2) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        Some(json!({
            "title": "Room Two",
            "participant_agent_ids": [h.lead_a_id, h.ic_a1_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_2 = RoomId::new(r2["room"]["id"].as_str().unwrap()).unwrap();

    // Mint an explicit room-scoped ephemeral worker token bound to `room_1`.
    let scoped = h
        .state
        .auth
        .issue_comms_turn_worker_token(
            h.org_id.clone(),
            h.lead_a_id.clone(),
            room_1.clone(),
            RoomTurnId::new("rturn_scoped_test").unwrap(),
            Some("comms:test".to_string()),
            Some(300),
        )
        .await
        .unwrap();
    let scoped_bearer = scoped.bearer_token.expose().to_string();

    // Allowed: reachable-agents
    let (st, _) = json_request(
        &h.app,
        Method::GET,
        "/api/v1/worker/comms/reachable-agents",
        &scoped_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Allowed: posting into the bound room `room_1`.
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_1}/messages"),
        &scoped_bearer,
        Some(json!({ "content": "Allowed inside bound room" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    // STRICTLY REJECTED (403): opening a new room from inside a room turn (prevents turn-cap bypass).
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &scoped_bearer,
        Some(json!({
            "title": "Bypass Room",
            "participant_agent_ids": [h.ic_a1_id],
            "initial_message": "Trying to bypass cap"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // STRICTLY REJECTED (403): accessing a DIFFERENT room (`room_2`) via messages, invite, escalate, close.
    for (suffix, body) in [
        ("messages", json!({ "content": "Cross-room post" })),
        ("invite", json!({ "agent_id": h.ic_a2_id })),
        ("escalate", json!({ "reason": "Cross-room escalate" })),
        ("close", json!({ "summary": "Cross-room close" })),
    ] {
        let (st, _) = json_request(
            &h.app,
            Method::POST,
            &format!("/api/v1/worker/comms/rooms/{room_2}/{suffix}"),
            &scoped_bearer,
            Some(body),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::FORBIDDEN,
            "room-scoped token must be rejected on other room endpoint `{suffix}`"
        );
    }

    // STRICTLY REJECTED (403): ticket mutation endpoints (`progress`, `questions`, `consultations`, `artifacts`, `pull-requests`).
    for (suffix, body) in [
        (
            "progress",
            json!({ "note": "progress", "elapsed_secs_delta": 1 }),
        ),
        ("questions", json!({ "question": "q?" })),
        (
            "consultations",
            json!({ "target_agent_id": h.ic_a1_id, "topic": "t", "prompt": "p" }),
        ),
        (
            "artifacts",
            json!({
                "category": "verbose_log",
                "file_name": "a.txt",
                "content_type": "text/plain",
                "encoding": "utf8",
                "body": "hello"
            }),
        ),
        (
            "pull-requests",
            json!({
                "repository": "example-org/core",
                "pr_number": 1,
                "pr_url": "https://github.com/example-org/core/pull/1",
                "head_branch": "feat/x",
                "base_branch": "main",
                "head_sha": "0123456789abcdef0123456789abcdef01234567"
            }),
        ),
    ] {
        let (st, _) = json_request(
            &h.app,
            Method::POST,
            &format!("/api/v1/worker/tasks/tkt_any/{suffix}"),
            &scoped_bearer,
            Some(body),
        )
        .await;
        assert_eq!(
            st,
            StatusCode::FORBIDDEN,
            "room-scoped token must be rejected on worker task endpoint `{suffix}`"
        );
    }

    // Defense-in-depth active-rooms cap per creator (`MAX_ACTIVE_COMMS_ROOMS_PER_AGENT == 10`).
    let mut created_rooms = Vec::new();
    for idx in 0..MAX_ACTIVE_COMMS_ROOMS_PER_AGENT {
        let (st, resp) = json_request(
            &h.app,
            Method::POST,
            "/api/v1/worker/comms/rooms",
            &h.tokens[&h.ic_a1_id],
            Some(json!({
                "title": format!("Capped Room {idx}"),
                "participant_agent_ids": [h.ic_a2_id],
                "initial_message": "Opening room"
            })),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
        created_rooms.push(resp["room"]["id"].as_str().unwrap().to_string());
    }

    // 11th active room by same creator is rejected with 409 Conflict.
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &h.tokens[&h.ic_a1_id],
        Some(json!({
            "title": "Over Cap Room",
            "participant_agent_ids": [h.ic_a2_id],
            "initial_message": "Should fail"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    // Closing one room frees capacity so a new room can be created again.
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{}/close", created_rooms[0]),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &h.tokens[&h.ic_a1_id],
        Some(json!({
            "title": "Replacement Room",
            "participant_agent_ids": [h.ic_a2_id],
            "initial_message": "Now allowed"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
}

struct ControlledCommsHarness {
    started_notify: Arc<tokio::sync::Notify>,
    release_notify: Arc<tokio::sync::Notify>,
    captured_token: Arc<Mutex<Option<String>>>,
    reply_text: String,
    hold_until_released: bool,
}

#[async_trait]
impl HarnessProvider for ControlledCommsHarness {
    fn runtime_kind(&self) -> RuntimeKind {
        RuntimeKind::Codex
    }

    fn descriptor(&self) -> HarnessProviderDescriptor {
        HarnessProviderDescriptor {
            runtime_kind: RuntimeKind::Codex,
            provider_id: "codex-controlled-mock".to_string(),
            display_name: "Codex Controlled Mock".to_string(),
            configured: true,
            models: vec!["gpt-5.3-codex".to_string()],
            capabilities: HarnessCapabilities {
                supports_streaming: true,
                supports_session_resume: false,
                supports_mcp: true,
                supports_steer: false,
                supports_interrupt: true,
                supports_worktree_edits: false,
            },
        }
    }

    async fn run_turn(
        &self,
        req: ChatProviderTurnRequest,
        _events: mpsc::Sender<ChatTurnEvent>,
    ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
        if let Some(ref bridge) = req.mcp_bridge {
            *self.captured_token.lock().unwrap() = Some(bridge.worker_token.expose().to_string());
        }
        self.started_notify.notify_waiters();
        if self.hold_until_released {
            self.release_notify.notified().await;
        }
        Ok(ChatProviderTurnOutput {
            new_handle: None,
            final_text: Some(self.reply_text.clone()),
            model: Some("gpt-5.3-codex".to_string()),
            interrupted: false,
        })
    }

    async fn interrupt_turn(
        &self,
        _session_id: &ChatSessionId,
        _turn_id: &ChatTurnId,
        _reason: &str,
    ) -> Result<(), ChatProviderError> {
        Ok(())
    }

    async fn steer_turn(
        &self,
        _session_id: &ChatSessionId,
        _turn_id: &ChatTurnId,
        _instruction: &str,
    ) -> Result<(), ChatProviderError> {
        Err(ChatProviderError::UnsupportedCapability("steer"))
    }
}

#[tokio::test]
async fn pause_interrupts_during_host_slot_wait_and_mid_run_turn_and_revokes_token() {
    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env.insert("DISPATCH_WEB_ORIGIN".into(), WEB_ORIGIN.into());
    let config = Arc::new(ServerConfig::from_map(&env).expect("valid config"));
    let session_store = Arc::new(InMemorySessionStore::new());
    let worker_store = Arc::new(InMemoryWorkerTokenStore::new());
    let now = Utc::now();
    let owner_bearer = format!("{NATIVE_OWNER_TOKEN_PREFIX}comms_h2_owner");
    session_store
        .create(OwnerSession::new(
            "sess_h2".into(),
            hash_native_owner_token(&owner_bearer),
            SessionKind::NativeBearer,
            "owner-h2".into(),
            None,
            None,
            None,
            now,
            now + ChronoDuration::hours(4),
        ))
        .await
        .unwrap();

    let auth = AuthService::new(
        Arc::clone(&config),
        session_store,
        worker_store,
        AuthPolicy::default(),
        system_clock(),
    );
    let backend = Arc::new(InMemoryOwnerBackend::new());
    let org_id = OrgId::new("org_h2").unwrap();
    let team_id = TeamId::new("team_h2").unwrap();
    let agent_a = AgentId::new("agent_h2_a").unwrap();
    let agent_b = AgentId::new("agent_h2_b").unwrap();

    backend
        .seed_organization(Organization::new(org_id.clone(), "H2 Org", "h2-org").unwrap())
        .await
        .unwrap();
    backend
        .seed_team(Team::new(team_id.clone(), org_id.clone(), "Team", "TM").unwrap())
        .await
        .unwrap();
    for aid in [&agent_a, &agent_b] {
        backend
            .seed_agent(
                Agent::new(
                    aid.clone(),
                    org_id.clone(),
                    team_id.clone(),
                    aid.as_str(),
                    "engineer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }

    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let captured_token = Arc::new(Mutex::new(None));
    let provider = Arc::new(ControlledCommsHarness {
        started_notify: Arc::clone(&started),
        release_notify: Arc::clone(&release),
        captured_token: Arc::clone(&captured_token),
        reply_text: "Never should finish".to_string(),
        hold_until_released: true,
    });

    let state = AppState::with_auth(config, auth.clone())
        .with_owner_backend(backend)
        .with_chat_provider(provider);
    let app = build_router(state.clone()).unwrap();

    // Part 1: Pause interrupts a turn blocked in HostConcurrencyScheduler::acquire (`wait_notify`).
    let host_id = dispatch_core::HostId::new(dispatch_core::LOCAL_HOST_ID).unwrap();
    state
        .hosts
        .scheduler()
        .update_limit(&org_id, &host_id, Some(1));
    let held_permit = state
        .hosts
        .scheduler()
        .acquire(
            org_id.clone(),
            host_id.clone(),
            Some(1),
            Arc::new(tokio::sync::Notify::new()),
        )
        .await;
    let dispatch_server::hosts::HostSlotAcquireOutcome::Acquired(held_permit) = held_permit else {
        panic!("expected to acquire exclusive host slot");
    };

    let (st, r_wait) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "Slot Wait Room",
            "participant_agent_ids": [agent_a, agent_b],
            "initial_message": "Start turn while slot busy",
            "mentioned_agent_ids": [agent_a]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_wait = RoomId::new(r_wait["room"]["id"].as_str().unwrap()).unwrap();

    // Wait until turn transitions to `running` (blocked on slot acquire).
    for _ in 0..80 {
        let (_, det) = json_request(
            &app,
            Method::GET,
            &format!("/api/v1/comms/rooms/{room_wait}"),
            &owner_bearer,
            None,
        )
        .await;
        if det["turns"][0]["status"] == "running" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    // Pause while host slot is STILL held -> must wake `wait_notify` and interrupt immediately!
    let (st, paused) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_wait}/pause"),
        &owner_bearer,
        Some(json!({ "reason": "Stop waiting" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(paused["interrupted_active_turn"], true);

    let mut settled_wait = false;
    for _ in 0..80 {
        let (_, det) = json_request(
            &app,
            Method::GET,
            &format!("/api/v1/comms/rooms/{room_wait}"),
            &owner_bearer,
            None,
        )
        .await;
        if det["turns"][0]["status"] == "interrupted" {
            settled_wait = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(
        settled_wait,
        "pause must interrupt a turn waiting in HostConcurrencyScheduler without releasing slot"
    );
    drop(held_permit);

    // Part 2: Pause cancels an in-flight hanging `provider.run_turn` via `cancel_notify`
    // AND immediately revokes its ephemeral worker token.
    let (st, r_run) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "Running Turn Cancel Room",
            "participant_agent_ids": [agent_a, agent_b],
            "initial_message": "Start hanging turn",
            "mentioned_agent_ids": [agent_a]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_run = RoomId::new(r_run["room"]["id"].as_str().unwrap()).unwrap();

    tokio::time::timeout(Duration::from_secs(2), started.notified())
        .await
        .expect("provider run_turn should start");

    let live_ephemeral = captured_token
        .lock()
        .unwrap()
        .clone()
        .expect("ephemeral token must be attached to mcp_bridge");
    // Token works while running.
    let (st, _) = json_request(
        &app,
        Method::GET,
        "/api/v1/worker/comms/reachable-agents",
        &live_ephemeral,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Pause while `run_turn` is STILL blocked (we never call `release.notify_waiters()`!).
    let (st, paused) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_run}/pause"),
        &owner_bearer,
        Some(json!({ "reason": "Cancel hanging provider" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(paused["interrupted_active_turn"], true);

    // Ephemeral token MUST be revoked immediately upon pause!
    let (st, _) = json_request(
        &app,
        Method::GET,
        "/api/v1/worker/comms/reachable-agents",
        &live_ephemeral,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);

    let mut settled_run = false;
    for _ in 0..80 {
        let (_, det) = json_request(
            &app,
            Method::GET,
            &format!("/api/v1/comms/rooms/{room_run}"),
            &owner_bearer,
            None,
        )
        .await;
        if det["turns"][0]["status"] == "interrupted" {
            settled_run = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    assert!(
        settled_run,
        "pause must cancel a hanging provider run_turn via cancel_notify"
    );
}

#[tokio::test]
async fn turn_cap_preserves_final_running_agent_reply_before_auto_pausing() {
    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env.insert("DISPATCH_WEB_ORIGIN".into(), WEB_ORIGIN.into());
    let config = Arc::new(ServerConfig::from_map(&env).expect("valid config"));
    let session_store = Arc::new(InMemorySessionStore::new());
    let worker_store = Arc::new(InMemoryWorkerTokenStore::new());
    let now = Utc::now();
    let owner_bearer = format!("{NATIVE_OWNER_TOKEN_PREFIX}comms_m4_owner");
    session_store
        .create(OwnerSession::new(
            "sess_m4".into(),
            hash_native_owner_token(&owner_bearer),
            SessionKind::NativeBearer,
            "owner-m4".into(),
            None,
            None,
            None,
            now,
            now + ChronoDuration::hours(4),
        ))
        .await
        .unwrap();

    let auth = AuthService::new(
        Arc::clone(&config),
        session_store,
        worker_store,
        AuthPolicy::default(),
        system_clock(),
    );
    let backend = Arc::new(InMemoryOwnerBackend::new());
    let org_id = OrgId::new("org_m4").unwrap();
    let team_id = TeamId::new("team_m4").unwrap();
    let agent_a = AgentId::new("agent_m4_a").unwrap();
    let agent_b = AgentId::new("agent_m4_b").unwrap();

    backend
        .seed_organization(Organization::new(org_id.clone(), "M4 Org", "m4-org").unwrap())
        .await
        .unwrap();
    backend
        .seed_team(Team::new(team_id.clone(), org_id.clone(), "Team", "TM").unwrap())
        .await
        .unwrap();
    for aid in [&agent_a, &agent_b] {
        backend
            .seed_agent(
                Agent::new(
                    aid.clone(),
                    org_id.clone(),
                    team_id.clone(),
                    aid.as_str(),
                    "engineer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }

    let started = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let provider = Arc::new(ControlledCommsHarness {
        started_notify: Arc::clone(&started),
        release_notify: Arc::clone(&release),
        captured_token: Arc::new(Mutex::new(None)),
        reply_text: "Final turn-limit reply preserved!".to_string(),
        hold_until_released: true,
    });
    let state = AppState::with_auth(config, auth.clone())
        .with_owner_backend(backend)
        .with_chat_provider(provider);
    let app = build_router(state).unwrap();

    // Room with `turn_limit = 1`: turn #1 begins running (turn_count == 1 == turn_limit).
    let (st, created) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "Final Turn Preserved",
            "participant_agent_ids": [agent_a, agent_b],
            "initial_message": "Kick off turn 1",
            "mentioned_agent_ids": [agent_a],
            "turn_limit": 1
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();

    tokio::time::timeout(Duration::from_secs(2), started.notified())
        .await
        .expect("turn 1 should start running");

    // While turn #1 is STILL running at `turn_count == 1 == turn_limit`, another message with an
    // `@mention` arrives. This MUST NOT eagerly pause the room and drop turn #1's reply!
    let (st, posted) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/messages"),
        &owner_bearer,
        Some(json!({
            "content": "Follow-up mention for B",
            "mentioned_agent_ids": [agent_b]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(posted["room"]["status"], "active");

    // Now let turn #1 finish. Its reply MUST be persisted, and THEN the room auto-pauses
    // when trying to claim turn #2!
    release.notify_waiters();

    let mut final_detail = None;
    for _ in 0..100 {
        let (_, det) = json_request(
            &app,
            Method::GET,
            &format!("/api/v1/comms/rooms/{room_id}"),
            &owner_bearer,
            None,
        )
        .await;
        if det["room"]["status"] == "paused" && det["turns"][0]["status"] == "completed" {
            final_detail = Some(det);
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let det = final_detail.expect("room must complete turn 1 and then auto-pause before turn 2");
    assert!(
        det["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["content"] == "Final turn-limit reply preserved!"),
        "final running turn's reply must not be dropped when turn cap is reached"
    );
    assert_eq!(det["turns"][1]["status"], "queued");
}

#[tokio::test]
async fn owner_reply_without_mentions_resumes_needs_owner_input_and_drains_queued_turns() {
    let h = setup_comms_harness().await;

    // Create a room, escalate it to `needs_owner_input`, and pre-enqueue a queued turn directly
    // (simulating a second mention already queued when the first agent escalated).
    let (st, created) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        Some(json!({
            "title": "Resume Without Mentions",
            "participant_agent_ids": [h.lead_a_id, h.ic_a1_id],
            "initial_message": "Opening topic"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();
    let init_msg_id =
        dispatch_core::RoomMessageId::new(created["messages"][0]["id"].as_str().unwrap()).unwrap();

    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/escalate"),
        &h.tokens[&h.lead_a_id],
        Some(json!({ "reason": "Need owner guidance" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Enqueue a turn while paused in `needs_owner_input`.
    h.state
        .owner
        .backend()
        .enqueue_comms_turns(&[dispatch_server::owner::backend::EnqueueCommsTurnInput {
            id: RoomTurnId::new("rturn_pending_resume").unwrap(),
            org_id: h.org_id.clone(),
            room_id: room_id.clone(),
            target_agent_id: h.ic_a1_id.clone(),
            triggered_by_message_id: init_msg_id,
        }])
        .await
        .unwrap();

    // Owner replies WITHOUT any `@mentions` -> must resume AND wake worker to drain queued turn!
    let (st, resp) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/messages"),
        &h.owner_bearer,
        Some(json!({ "content": "Approved, proceed with option A." })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(resp["room"]["status"], "active");

    let settled = wait_until_turns_settled(&h, &room_id).await;
    assert_eq!(settled["room"]["turn_count"], 1);
    assert_eq!(settled["turns"][0]["status"], "completed");
}

#[tokio::test]
async fn team_reassignment_removes_agent_from_old_intra_team_rooms_and_blocks_posting() {
    let h = setup_comms_harness().await;

    // 1. Multi-member intra-team room on Team A (IC A1 + IC A2).
    let (st, created) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &h.tokens[&h.ic_a1_id],
        Some(json!({
            "title": "Alpha Internal Room",
            "participant_agent_ids": [h.ic_a2_id],
            "initial_message": "Alpha private discussion"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(created["room"]["kind"], "intra_team");
    let multi_room = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();

    // 2. Single-member intra-team room on Team A (only IC A1).
    let (st, solo_created) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        Some(json!({
            "title": "Solo Alpha Room",
            "participant_agent_ids": [h.ic_a1_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(solo_created["room"]["kind"], "intra_team");
    let solo_room = RoomId::new(solo_created["room"]["id"].as_str().unwrap()).unwrap();

    // Move IC A1 from Team A to Team B via PATCH /api/v1/agents/{agent_id}.
    let (st, _) = json_request(
        &h.app,
        Method::PATCH,
        &format!("/api/v1/agents/{}", h.ic_a1_id),
        &h.owner_bearer,
        Some(json!({ "team_id": h.team_b })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // IC A1 was removed from `multi_room` and CANNOT post into their old team's room anymore.
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{multi_room}/messages"),
        &h.tokens[&h.ic_a1_id],
        Some(json!({ "content": "Trying to post after team move" })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, multi_det) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{multi_room}"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let remaining_ids: Vec<&str> = multi_det["participants"]
        .as_array()
        .unwrap()
        .iter()
        .map(|p| p["agent_id"].as_str().unwrap())
        .collect();
    assert_eq!(remaining_ids, vec![h.ic_a2_id.as_str()]);

    // `solo_room` had 0 remaining participants and was paused cleanly.
    let (st, solo_det) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{solo_room}"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(solo_det["room"]["status"], "paused");
    assert!(solo_det["participants"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn idempotent_escalation_active_status_checks_and_redacted_close_summary() {
    let h = setup_comms_harness().await;

    // Secret in title/topic is redacted on room creation!
    let secret = "ghp_1234567890abcdef1234567890abcdef1234";
    let (st, created) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        Some(json!({
            "title": format!("Token check {secret}"),
            "topic": format!("Topic with {secret}"),
            "participant_agent_ids": [h.lead_a_id, h.ic_a1_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert!(!created["room"]["title"].as_str().unwrap().contains(secret));
    assert!(!created["room"]["topic"].as_str().unwrap().contains(secret));
    let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();

    // L1: First escalation creates Decision Inbox card; second escalation is idempotent
    // and returns the exact same card ID without creating a duplicate.
    let (st, esc1) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/escalate"),
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "reason": format!("Need sign-off (leaked {secret})"),
            "question": format!("Confirm secret handling {secret}?")
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let card_1 = esc1["escalation_card_id"].as_str().unwrap().to_string();
    assert!(
        !esc1["room"]["pause_reason"]
            .as_str()
            .unwrap()
            .contains(secret)
    );

    let (st, esc2) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/escalate"),
        &h.tokens[&h.ic_a1_id],
        Some(json!({ "reason": "Duplicate escalation attempt" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(esc2["escalation_card_id"].as_str(), Some(card_1.as_str()));

    let (st, inbox) =
        json_request(&h.app, Method::GET, "/api/v1/inbox", &h.owner_bearer, None).await;
    assert_eq!(st, StatusCode::OK);
    let room_cards: Vec<_> = inbox["cards"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["comms_room_id"] == room_id.as_str())
        .collect();
    assert_eq!(
        room_cards.len(),
        1,
        "idempotent escalation must not duplicate cards"
    );

    // L1: Escalating an owner-paused room returns 409 Conflict.
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/pause"),
        &h.owner_bearer,
        Some(json!({ "reason": "Owner pause" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/escalate"),
        &h.tokens[&h.lead_a_id],
        Some(json!({ "reason": "Cannot escalate paused room" })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    // L3: Paused agent cannot escalate or close a room.
    let (st, _) = json_request(
        &h.app,
        Method::PATCH,
        &format!("/api/v1/agents/{}", h.ic_a1_id),
        &h.owner_bearer,
        Some(json!({ "availability": "paused" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/close"),
        &h.tokens[&h.ic_a1_id],
        Some(json!({ "summary": "Paused agent close" })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/escalate"),
        &h.tokens[&h.ic_a1_id],
        Some(json!({ "reason": "Paused agent escalate" })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // L4 + M8: Active participant closes room with a summary containing a secret -> summary is
    // redacted, persisted via normal message path, and emits `message_posted` event!
    let (st, closed) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/close"),
        &h.tokens[&h.lead_a_id],
        Some(json!({ "summary": format!("Resolved cleanly without leaking {secret}") })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(closed["room"]["status"], "closed");

    let (st, det) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{room_id}"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let msgs = det["messages"].as_array().unwrap();
    assert_eq!(msgs.len(), 1);
    assert!(!msgs[0]["content"].as_str().unwrap().contains(secret));
    assert!(
        msgs[0]["content"]
            .as_str()
            .unwrap()
            .contains("Resolved cleanly without leaking")
    );
    assert!(
        det["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["event_type"] == "message_posted"),
        "worker close summary must emit message_posted event"
    );
}

#[tokio::test]
async fn model_policy_lookup_error_fails_comms_turn_closed() {
    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env.insert("DISPATCH_WEB_ORIGIN".into(), WEB_ORIGIN.into());
    let config = Arc::new(ServerConfig::from_map(&env).expect("valid config"));
    let session_store = Arc::new(InMemorySessionStore::new());
    let worker_store = Arc::new(InMemoryWorkerTokenStore::new());
    let now = Utc::now();
    let owner_bearer = format!("{NATIVE_OWNER_TOKEN_PREFIX}comms_m7_owner");
    session_store
        .create(OwnerSession::new(
            "sess_m7".into(),
            hash_native_owner_token(&owner_bearer),
            SessionKind::NativeBearer,
            "owner-m7".into(),
            None,
            None,
            None,
            now,
            now + ChronoDuration::hours(4),
        ))
        .await
        .unwrap();

    let auth = AuthService::new(
        Arc::clone(&config),
        session_store,
        worker_store,
        AuthPolicy::default(),
        system_clock(),
    );
    let backend = Arc::new(InMemoryOwnerBackend::new());
    let org_id = OrgId::new("org_m7").unwrap();
    let team_id = TeamId::new("team_m7").unwrap();
    let agent_a = AgentId::new("agent_m7_a").unwrap();
    backend
        .seed_organization(Organization::new(org_id.clone(), "M7 Org", "m7-org").unwrap())
        .await
        .unwrap();
    backend
        .seed_team(Team::new(team_id.clone(), org_id.clone(), "Team", "TM").unwrap())
        .await
        .unwrap();
    backend
        .seed_agent(
            Agent::new(
                agent_a.clone(),
                org_id.clone(),
                team_id.clone(),
                "Agent M7",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    backend.set_fail_org_runtime_model_policy_reads(true).await;

    let (provider, recorded) = RecordingCommsHarness::new("MUST NOT EXECUTE");
    let state = AppState::with_auth(config, auth)
        .with_owner_backend(backend)
        .with_chat_provider(Arc::new(provider));
    let app = build_router(state).unwrap();

    let (st, created) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "Fail Closed Policy Room",
            "participant_agent_ids": [agent_a],
            "initial_message": "Run turn",
            "mentioned_agent_ids": [agent_a]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();

    let mut failed_det = None;
    for _ in 0..80 {
        let (_, det) = json_request(
            &app,
            Method::GET,
            &format!("/api/v1/comms/rooms/{room_id}"),
            &owner_bearer,
            None,
        )
        .await;
        if det["turns"][0]["status"] == "failed" {
            failed_det = Some(det);
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let det = failed_det.expect("turn must fail closed when policy lookup errors");
    assert!(
        det["turns"][0]["error_message"]
            .as_str()
            .unwrap()
            .contains("Failed to verify organization model policy")
    );
    assert!(
        recorded.lock().unwrap().is_empty(),
        "harness provider must never be invoked when model policy lookup fails"
    );
}
