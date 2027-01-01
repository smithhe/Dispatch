//! End-to-end integration tests for Structured Agent-to-Agent Communication & Async Multi-Agent
//! Rooms: org hierarchy (`teams.lead_agent_id`, `agents.reports_to`), fail-closed communication
//! topology, Lead-brokered invites, strict `PlanReadOnly` turn runner, ephemeral MCP tokens,
//! 60-turn auto-pause + Continue (+20), max-3 mentions, escalation -> Decision Inbox, and parent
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
                supports_native_compact: false,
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

    // Wait for Lead B's async `@mention` turn to finish and verify `ApprovalRequired` + bridge!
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
            ChatAutonomyMode::ApprovalRequired,
            "room turns MUST ALWAYS execute in ApprovalRequired mode even for FullAccess agents"
        );
        assert!(
            recorded[0].approval_bridge.is_some(),
            "room turns must wire CommsRoomApprovalBridge"
        );
        assert!(recorded[0].working_directory.is_none());
        assert!(recorded[0].mcp_bridge.is_some());
        assert!(
            recorded[0]
                .workspace_context
                .contains("Safe read-only inspection")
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

    //    - Lead A invites IC A2 so the room has 5 active participants for max-3 mention testing.
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/invite"),
        &h.tokens[&h.lead_a_id],
        Some(json!({ "agent_id": h.ic_a2_id })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    // 5. Max 3 mentions enforced (3 allowed, >3 rejected with 400).
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/messages"),
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "content": "Trying to ping 4 agents",
            "mentioned_agent_ids": [h.lead_b_id, h.ic_a1_id, h.ic_a2_id, h.ic_b1_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    let (st, ok_three) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/messages"),
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "content": "Looping in 3 agents",
            "mentioned_agent_ids": [h.lead_b_id, h.ic_a1_id, h.ic_b1_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(
        ok_three["message"]["mentioned_agent_ids"]
            .as_array()
            .unwrap()
            .len(),
        3
    );
}

#[tokio::test]
async fn turn_limit_auto_pauses_and_continue_extends_by_twenty_and_resumes_queued_turn() {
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
            .contains("Turn limit reached (2 turns). Continue (+20 turns) or Close.")
    );

    // Owner clicks Continue -> extends `turn_limit` by +20 (2 -> 22), sets active, and runs queued turn!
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
    assert_eq!(continued["room"]["turn_limit"], 22);

    let after = wait_until_turns_settled(&h, &room_id).await;
    assert_eq!(after["room"]["turn_count"], 3);
    assert_eq!(after["room"]["turn_limit"], 22);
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

    // STRICTLY REJECTED (403): ticket context and child-ticket endpoints on room-scoped tokens.
    let (st, _) = json_request(
        &h.app,
        Method::GET,
        "/api/v1/worker/tasks/tkt_dummy/context",
        &scoped_bearer,
        None,
    )
    .await;
    assert_eq!(
        st,
        StatusCode::FORBIDDEN,
        "room-scoped token must be rejected on GET /worker/tasks/{{ticket_id}}/context"
    );

    let (st, _) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/tasks/tkt_dummy/child-tickets",
        &scoped_bearer,
        Some(json!({ "title": "Forbidden child ticket", "description": "no" })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::FORBIDDEN,
        "room-scoped token must be rejected on POST /worker/tasks/{{ticket_id}}/child-tickets"
    );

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
                supports_native_compact: false,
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

#[tokio::test]
async fn active_turn_self_close_and_self_escalate_do_not_self_interrupt_while_other_callers_do() {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tokio::sync::Notify;

    struct TurnActionHarness {
        entered_notify: Arc<Notify>,
        release_notify: Arc<Notify>,
        interrupt_count: Arc<AtomicUsize>,
        captured_token: Arc<Mutex<Option<(String, String)>>>,
        auto_call_path: Arc<Mutex<Option<(Router, String, Value)>>>,
    }

    #[async_trait]
    impl HarnessProvider for TurnActionHarness {
        fn runtime_kind(&self) -> RuntimeKind {
            RuntimeKind::Codex
        }

        fn descriptor(&self) -> HarnessProviderDescriptor {
            HarnessProviderDescriptor {
                runtime_kind: RuntimeKind::Codex,
                provider_id: "codex-turn-action-mock".to_string(),
                display_name: "Codex Turn Action Mock".to_string(),
                configured: true,
                models: vec!["gpt-5.3-codex".to_string()],
                capabilities: HarnessCapabilities {
                    supports_streaming: true,
                    supports_session_resume: false,
                    supports_mcp: true,
                    supports_steer: false,
                    supports_interrupt: true,
                    supports_worktree_edits: false,
                    supports_native_compact: false,
                },
            }
        }

        async fn run_turn(
            &self,
            req: ChatProviderTurnRequest,
            _events: mpsc::Sender<ChatTurnEvent>,
        ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
            let bridge = req.mcp_bridge.expect("room turn must carry MCP bridge");
            let token = bridge.worker_token.expose().to_string();
            let room_id = bridge
                .extra_env
                .get("DISPATCH_COMMS_ROOM_ID")
                .cloned()
                .unwrap_or_default();
            *self.captured_token.lock().unwrap() = Some((room_id, token.clone()));
            self.entered_notify.notify_waiters();

            let maybe_call = self.auto_call_path.lock().unwrap().take();
            if let Some((router, path, body)) = maybe_call {
                let (st, resp) =
                    json_request(&router, Method::POST, &path, &token, Some(body)).await;
                assert_eq!(
                    st,
                    StatusCode::OK,
                    "self-action from inside active turn must succeed cleanly: {resp}"
                );
                if let Some(interrupted) = resp.get("interrupted_active_turn") {
                    assert_eq!(
                        interrupted,
                        &json!(false),
                        "closing room from inside active turn must NOT self-interrupt"
                    );
                }
            } else {
                self.release_notify.notified().await;
            }

            Ok(ChatProviderTurnOutput {
                new_handle: None,
                final_text: Some("Completed cleanly".to_string()),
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
            self.interrupt_count.fetch_add(1, Ordering::SeqCst);
            self.release_notify.notify_waiters();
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

    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env.insert("DISPATCH_WEB_ORIGIN".into(), WEB_ORIGIN.into());
    let config = Arc::new(ServerConfig::from_map(&env).expect("valid config"));
    let session_store = Arc::new(InMemorySessionStore::new());
    let worker_store = Arc::new(InMemoryWorkerTokenStore::new());
    let now = Utc::now();
    let owner_bearer = format!("{NATIVE_OWNER_TOKEN_PREFIX}comms_self_int_owner");
    session_store
        .create(OwnerSession::new(
            "sess_self_int".into(),
            hash_native_owner_token(&owner_bearer),
            SessionKind::NativeBearer,
            "owner-self-int".into(),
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
    let org_id = OrgId::new("org_self_int").unwrap();
    let team_id = TeamId::new("team_self_int").unwrap();
    let agent_a = AgentId::new("agent_self_a").unwrap();
    let agent_b = AgentId::new("agent_self_b").unwrap();
    backend
        .seed_organization(Organization::new(org_id.clone(), "SelfInt", "self-int").unwrap())
        .await
        .unwrap();
    backend
        .seed_team(Team::new(team_id.clone(), org_id.clone(), "Core", "COR").unwrap())
        .await
        .unwrap();
    for (aid, name) in [(&agent_a, "Agent A"), (&agent_b, "Agent B")] {
        backend
            .seed_agent(
                Agent::new(
                    aid.clone(),
                    org_id.clone(),
                    team_id.clone(),
                    name,
                    "engineer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }
    let token_b = auth
        .issue_worker_token(org_id.clone(), agent_b.clone(), None, Some(3600))
        .await
        .unwrap()
        .bearer_token
        .expose()
        .to_string();

    let entered_notify = Arc::new(Notify::new());
    let release_notify = Arc::new(Notify::new());
    let interrupt_count = Arc::new(AtomicUsize::new(0));
    let captured_token = Arc::new(Mutex::new(None));
    let auto_call_path = Arc::new(Mutex::new(None));

    let provider = Arc::new(TurnActionHarness {
        entered_notify: Arc::clone(&entered_notify),
        release_notify: Arc::clone(&release_notify),
        interrupt_count: Arc::clone(&interrupt_count),
        captured_token: Arc::clone(&captured_token),
        auto_call_path: Arc::clone(&auto_call_path),
    });

    let state = AppState::with_auth(config, auth)
        .with_owner_backend(backend)
        .with_chat_provider(provider);
    let app = build_router(state).unwrap();

    // 1. Self-close from inside active turn: must NOT self-interrupt and turn must complete.
    let (st, r1) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "Self Close Room",
            "participant_agent_ids": [agent_a, agent_b]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_1 = RoomId::new(r1["room"]["id"].as_str().unwrap()).unwrap();
    *auto_call_path.lock().unwrap() = Some((
        app.clone(),
        format!("/api/v1/worker/comms/rooms/{room_1}/close"),
        json!({ "summary": "Wrapping up from inside turn" }),
    ));
    let (st, _) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_1}/messages"),
        &owner_bearer,
        Some(json!({ "content": "Close when ready", "mentioned_agent_ids": [agent_a] })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    let mut settled_1 = None;
    for _ in 0..80 {
        let (_, det) = json_request(
            &app,
            Method::GET,
            &format!("/api/v1/comms/rooms/{room_1}"),
            &owner_bearer,
            None,
        )
        .await;
        if det["turns"][0]["status"] != "queued" && det["turns"][0]["status"] != "running" {
            settled_1 = Some(det);
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let det1 = settled_1.expect("self-close turn settled");
    assert_eq!(det1["room"]["status"], "closed");
    assert_eq!(
        det1["turns"][0]["status"], "completed",
        "active turn calling close_agent_room must finish as completed, not interrupted"
    );
    assert_eq!(interrupt_count.load(Ordering::SeqCst), 0);

    // 2. Self-escalate from inside active turn: must NOT self-interrupt and turn must complete.
    let (st, r2) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "Self Escalate Room",
            "participant_agent_ids": [agent_a, agent_b]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_2 = RoomId::new(r2["room"]["id"].as_str().unwrap()).unwrap();
    *auto_call_path.lock().unwrap() = Some((
        app.clone(),
        format!("/api/v1/worker/comms/rooms/{room_2}/escalate"),
        json!({ "reason": "Need human sign-off from inside turn" }),
    ));
    let (st, _) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_2}/messages"),
        &owner_bearer,
        Some(json!({ "content": "Escalate if blocked", "mentioned_agent_ids": [agent_a] })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    let mut settled_2 = None;
    for _ in 0..80 {
        let (_, det) = json_request(
            &app,
            Method::GET,
            &format!("/api/v1/comms/rooms/{room_2}"),
            &owner_bearer,
            None,
        )
        .await;
        if det["turns"][0]["status"] != "queued" && det["turns"][0]["status"] != "running" {
            settled_2 = Some(det);
            break;
        }
        tokio::time::sleep(Duration::from_millis(15)).await;
    }
    let det2 = settled_2.expect("self-escalate turn settled");
    assert_eq!(det2["room"]["status"], "needs_owner_input");
    assert_eq!(det2["turns"][0]["status"], "completed");
    assert_eq!(interrupt_count.load(Ordering::SeqCst), 0);

    // 3. Another caller (`agent_b`) closing room while `agent_a` has an active turn MUST interrupt it.
    let (st, r3) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "External Close Room",
            "participant_agent_ids": [agent_a, agent_b]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_3 = RoomId::new(r3["room"]["id"].as_str().unwrap()).unwrap();
    let entered = entered_notify.notified();
    tokio::pin!(entered);
    entered.as_mut().enable();
    let (st, _) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_3}/messages"),
        &owner_bearer,
        Some(json!({ "content": "Start long turn", "mentioned_agent_ids": [agent_a] })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    entered.await;

    let (st, close_resp) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_3}/close"),
        &token_b,
        Some(json!({ "summary": "Closed by peer" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(close_resp["interrupted_active_turn"], true);
    assert!(interrupt_count.load(Ordering::SeqCst) >= 1);

    // 4. Another caller (`agent_b`) escalating room while `agent_a` has an active turn MUST interrupt it.
    let before_escalate_interrupts = interrupt_count.load(Ordering::SeqCst);
    let (st, r4) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "External Escalate Room",
            "participant_agent_ids": [agent_a, agent_b]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_4 = RoomId::new(r4["room"]["id"].as_str().unwrap()).unwrap();
    let entered4 = entered_notify.notified();
    tokio::pin!(entered4);
    entered4.as_mut().enable();
    let (st, _) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_4}/messages"),
        &owner_bearer,
        Some(json!({ "content": "Start long turn 4", "mentioned_agent_ids": [agent_a] })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    entered4.await;

    let (st, _) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_4}/escalate"),
        &token_b,
        Some(json!({ "reason": "Peer escalating mid-turn" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        interrupt_count.load(Ordering::SeqCst) > before_escalate_interrupts,
        "external worker escalation must interrupt another caller's active turn"
    );
}

#[tokio::test]
async fn invite_participant_as_worker_requires_active_room_status() {
    let h = setup_comms_harness().await;
    // Promote `lead_a_id` to Team Alpha's team lead so it is authorized to invite teammates.
    let (st, _) = json_request(
        &h.app,
        Method::PATCH,
        &format!("/api/v1/teams/{}", h.team_a),
        &h.owner_bearer,
        Some(json!({ "lead_agent_id": h.lead_a_id })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let lead_a_token = h.tokens.get(&h.lead_a_id).unwrap();

    let (st, created) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        Some(json!({
            "title": "Invite Status Gate Room",
            "participant_agent_ids": [h.lead_a_id, h.ic_a1_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();

    // Pause room -> worker invite must fail with 409 Conflict.
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/pause"),
        &h.owner_bearer,
        Some(json!({ "reason": "Paused" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/invite"),
        lead_a_token,
        Some(json!({ "agent_id": h.ic_a2_id })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    // Resume via continue, then escalate to needs_owner_input -> worker invite must fail with 409.
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/continue"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/escalate"),
        lead_a_token,
        Some(json!({ "reason": "Needs decision" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/invite"),
        lead_a_token,
        Some(json!({ "agent_id": h.ic_a2_id })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    // Resume via owner chime-in -> Active -> worker invite succeeds.
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/messages"),
        &h.owner_bearer,
        Some(json!({ "content": "Go ahead" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/invite"),
        lead_a_token,
        Some(json!({ "agent_id": h.ic_a2_id })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
}

#[tokio::test]
async fn escalate_room_handles_archived_products_and_mismatched_project_ticket_bindings() {
    use dispatch_core::{
        Product, ProductStatus, ProjectId, ProjectUsage, TicketId, TicketStage, TicketWorkflow,
    };
    use dispatch_server::db::{ProjectRecord, ProjectStatus, TicketRecord};
    use dispatch_server::owner::OwnerBackend;

    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env.insert("DISPATCH_WEB_ORIGIN".into(), WEB_ORIGIN.into());
    let config = Arc::new(ServerConfig::from_map(&env).expect("valid config"));
    let session_store = Arc::new(InMemorySessionStore::new());
    let worker_store = Arc::new(InMemoryWorkerTokenStore::new());
    let now = Utc::now();
    let owner_bearer = format!("{NATIVE_OWNER_TOKEN_PREFIX}comms_esc_prod_owner");
    session_store
        .create(OwnerSession::new(
            "sess_esc_prod".into(),
            hash_native_owner_token(&owner_bearer),
            SessionKind::NativeBearer,
            "owner-esc-prod".into(),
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
    let org_id = OrgId::new("org_esc_prod").unwrap();
    let team_id = TeamId::new("team_esc_prod").unwrap();
    let agent_a = AgentId::new("agent_esc_a").unwrap();
    let prod_archived = ProductId::new("prod_archived").unwrap();
    let prod_active_a = ProductId::new("prod_active_a").unwrap();
    let prod_active_b = ProductId::new("prod_active_b").unwrap();
    let proj_b = ProjectId::new("proj_b").unwrap();
    let tkt_b = TicketId::new("tkt_b").unwrap();

    backend
        .seed_organization(Organization::new(org_id.clone(), "Esc Org", "esc-org").unwrap())
        .await
        .unwrap();
    backend
        .seed_team(Team::new(team_id.clone(), org_id.clone(), "Core", "COR").unwrap())
        .await
        .unwrap();
    backend
        .seed_agent(
            Agent::new(
                agent_a.clone(),
                org_id.clone(),
                team_id.clone(),
                "Agent Esc",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    // Initially seed ONLY an archived product to test archived-only org degradation.
    backend
        .seed_product(
            Product::new(
                prod_archived.clone(),
                org_id.clone(),
                "Archived",
                "archived",
                "",
                ProductStatus::Archived,
            )
            .unwrap(),
        )
        .await;

    let token_a = auth
        .issue_worker_token(org_id.clone(), agent_a.clone(), None, Some(3600))
        .await
        .unwrap()
        .bearer_token
        .expose()
        .to_string();

    let state = AppState::with_auth(config, auth)
        .with_owner_backend(Arc::clone(&backend) as Arc<dyn OwnerBackend>);
    let app = build_router(state).unwrap();

    // Case 1: Org with ONLY archived products + room.product_id = None -> degrades to card = None.
    let (st, r1) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "Archived Only Org Room",
            "participant_agent_ids": [agent_a]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_1 = RoomId::new(r1["room"]["id"].as_str().unwrap()).unwrap();
    let (st, esc_1) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_1}/escalate"),
        &token_a,
        Some(json!({ "reason": "Blocked in archived-only org" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "must not fail with 409: {esc_1}");
    assert_eq!(esc_1["room"]["status"], "needs_owner_input");
    assert!(esc_1["escalation_card_id"].is_null());

    // Now seed two active products + a project & ticket belonging to `prod_active_b`.
    backend
        .seed_product(
            Product::new(
                prod_active_a.clone(),
                org_id.clone(),
                "Active A",
                "active-a",
                "",
                ProductStatus::Active,
            )
            .unwrap(),
        )
        .await;
    backend
        .seed_product(
            Product::new(
                prod_active_b.clone(),
                org_id.clone(),
                "Active B",
                "active-b",
                "",
                ProductStatus::Active,
            )
            .unwrap(),
        )
        .await;
    backend
        .seed_project(ProjectRecord {
            id: proj_b.clone(),
            org_id: org_id.clone(),
            product_id: prod_active_b.clone(),
            title: "Project B".to_string(),
            description: String::new(),
            status: ProjectStatus::Active,
            usage: ProjectUsage::default(),
            created_at: now,
            updated_at: now,
        })
        .await;
    backend
        .seed_ticket(TicketRecord {
            id: tkt_b.clone(),
            org_id: org_id.clone(),
            product_id: prod_active_b.clone(),
            project_id: proj_b.clone(),
            parent_ticket_id: None,
            assigned_agent_id: Some(agent_a.clone()),
            linear_issue_id: None,
            title: "Ticket B".to_string(),
            description: String::new(),
            workflow: TicketWorkflow::new(TicketStage::InProgress).unwrap(),
            created_at: now,
            updated_at: now,
        })
        .await;

    // Case 2: Room explicitly bound to an archived product -> degrades cleanly to card = None.
    let (st, r2) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "Archived Room Product",
            "participant_agent_ids": [agent_a],
            "product_id": prod_archived
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_2 = RoomId::new(r2["room"]["id"].as_str().unwrap()).unwrap();
    let (st, esc_2) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_2}/escalate"),
        &token_a,
        Some(json!({ "reason": "Room product was archived" })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "archived room.product_id must not 409: {esc_2}"
    );
    assert_eq!(esc_2["room"]["status"], "needs_owner_input");
    assert!(esc_2["escalation_card_id"].is_null());

    // Case 3: Room bound to `prod_active_a` but with mismatched `proj_b`/`tkt_b` (from `prod_active_b`).
    // Must create card on `prod_active_a` and strip mismatched project_id/ticket_id to avoid FK failure.
    let (st, r3) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "Mismatched Context Room",
            "participant_agent_ids": [agent_a],
            "product_id": prod_active_a,
            "project_id": proj_b,
            "ticket_id": tkt_b
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_3 = RoomId::new(r3["room"]["id"].as_str().unwrap()).unwrap();
    let (st, esc_3) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_3}/escalate"),
        &token_a,
        Some(json!({ "reason": "Mismatched project/ticket product" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let card_3_id =
        dispatch_core::DecisionCardId::new(esc_3["escalation_card_id"].as_str().unwrap()).unwrap();
    let card_3 = backend
        .get_decision_card_record(&org_id, &card_3_id)
        .await
        .unwrap()
        .expect("card 3 exists");
    assert_eq!(card_3.card.product_id(), &prod_active_a);
    assert!(
        card_3.card.project_id().is_none(),
        "mismatched project_id must not be attached to card"
    );
    assert!(
        card_3.card.ticket_id().is_none(),
        "mismatched ticket_id must not be attached to card"
    );

    // Case 4: Room has `product_id: None` but valid `proj_b`/`tkt_b` -> derives `prod_active_b`
    // and attaches matching `proj_b`/`tkt_b`.
    let (st, r4) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "Derived From Ticket Room",
            "participant_agent_ids": [agent_a],
            "project_id": proj_b,
            "ticket_id": tkt_b
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_4 = RoomId::new(r4["room"]["id"].as_str().unwrap()).unwrap();
    let (st, esc_4) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_4}/escalate"),
        &token_a,
        Some(json!({ "reason": "Derive product from ticket" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let card_4_id =
        dispatch_core::DecisionCardId::new(esc_4["escalation_card_id"].as_str().unwrap()).unwrap();
    let card_4 = backend
        .get_decision_card_record(&org_id, &card_4_id)
        .await
        .unwrap()
        .expect("card 4 exists");
    assert_eq!(card_4.card.product_id(), &prod_active_b);
    assert_eq!(card_4.card.project_id(), Some(&proj_b));
    assert_eq!(card_4.card.ticket_id(), Some(&tkt_b));

    // Case 5: Room has `project_id` and `ticket_id` belonging to the SAME active product
    // (`prod_active_b`) but DIFFERENT projects (`proj_b_2` vs `proj_b`).
    // Must keep `proj_b_2` and drop `tkt_b` so the 4-column composite FK on `decision_cards`
    // `(org_id, product_id, project_id, ticket_id)` is never violated on PostgreSQL.
    let proj_b_2 = ProjectId::new("proj_b_2").unwrap();
    backend
        .seed_project(ProjectRecord {
            id: proj_b_2.clone(),
            org_id: org_id.clone(),
            product_id: prod_active_b.clone(),
            title: "Project B2".to_string(),
            description: String::new(),
            status: ProjectStatus::Active,
            usage: ProjectUsage::default(),
            created_at: now,
            updated_at: now,
        })
        .await;
    let (st, r5) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "Same Product Different Project Ticket Room",
            "participant_agent_ids": [agent_a],
            "product_id": prod_active_b,
            "project_id": proj_b_2,
            "ticket_id": tkt_b
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_5 = RoomId::new(r5["room"]["id"].as_str().unwrap()).unwrap();
    let (st, esc_5) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_5}/escalate"),
        &token_a,
        Some(json!({ "reason": "Mismatched project/ticket within same product" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "must not fail FK check: {esc_5}");
    let card_5_id =
        dispatch_core::DecisionCardId::new(esc_5["escalation_card_id"].as_str().unwrap()).unwrap();
    let card_5 = backend
        .get_decision_card_record(&org_id, &card_5_id)
        .await
        .unwrap()
        .expect("card 5 exists");
    assert_eq!(card_5.card.product_id(), &prod_active_b);
    assert_eq!(card_5.card.project_id(), Some(&proj_b_2));
    assert!(
        card_5.card.ticket_id().is_none(),
        "ticket from a different project in the same product must be dropped to preserve composite FK"
    );

    // Case 6: Room has `project_id: None` and valid `ticket_id: tkt_b` -> backfills `card_project_id`
    // from the matched ticket so `(org_id, product_id, project_id, ticket_id)` is fully consistent.
    let (st, r6) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "Ticket Only Room",
            "participant_agent_ids": [agent_a],
            "product_id": prod_active_b,
            "ticket_id": tkt_b
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_6 = RoomId::new(r6["room"]["id"].as_str().unwrap()).unwrap();
    let (st, esc_6) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_6}/escalate"),
        &token_a,
        Some(json!({ "reason": "Ticket-only room context" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let card_6_id =
        dispatch_core::DecisionCardId::new(esc_6["escalation_card_id"].as_str().unwrap()).unwrap();
    let card_6 = backend
        .get_decision_card_record(&org_id, &card_6_id)
        .await
        .unwrap()
        .expect("card 6 exists");
    assert_eq!(card_6.card.product_id(), &prod_active_b);
    assert_eq!(card_6.card.project_id(), Some(&proj_b));
    assert_eq!(card_6.card.ticket_id(), Some(&tkt_b));
}

#[tokio::test]
async fn initial_message_post_redaction_overflow_fails_before_creating_room_or_chat_chip() {
    let h = setup_comms_harness().await;
    let lead_a_token = h.tokens.get(&h.lead_a_id).unwrap();

    // Create a parent /chat session so we also verify no dangling jump chip is emitted.
    let (st, chat_created) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/chat/sessions",
        &h.owner_bearer,
        Some(json!({
            "org_id": h.org_id,
            "agent_id": h.lead_a_id,
            "scope_kind": ChatScopeKind::Workspace,
            "title": "Pre-Redaction Validation Chat"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let parent_chat_id = chat_created["session"]["id"].as_str().unwrap().to_string();

    // ` ghp_1` has a valid token start boundary and `ghp_1` (5 bytes) redacts to `[REDACTED]`
    // (10 bytes), expanding length by +5 bytes past `MAX_COMMS_MESSAGE_CONTENT_LEN` even though
    // the raw message passes raw length validation!
    let pad_len = dispatch_core::MAX_COMMS_MESSAGE_CONTENT_LEN - 6;
    let expanding_msg = format!("{} ghp_1", "a".repeat(pad_len));
    assert_eq!(
        expanding_msg.len(),
        dispatch_core::MAX_COMMS_MESSAGE_CONTENT_LEN
    );

    // 1. Owner create room must fail with 400 and leave 0 rooms created.
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        Some(json!({
            "title": "Should Not Be Created By Owner",
            "participant_agent_ids": [h.lead_a_id],
            "initial_message": expanding_msg,
            "mentioned_agent_ids": [h.lead_a_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    // 2. Worker open room must fail with 400 and leave 0 rooms and 0 parent /chat chips.
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        lead_a_token,
        Some(json!({
            "title": "Should Not Be Created By Worker",
            "participant_agent_ids": [h.ic_a1_id],
            "initial_message": expanding_msg,
            "mentioned_agent_ids": [h.ic_a1_id],
            "parent_chat_session_id": parent_chat_id
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);

    let (st, list) = json_request(
        &h.app,
        Method::GET,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        list["rooms"].as_array().unwrap().is_empty(),
        "failed post-redaction validation must not leave orphaned rooms"
    );

    let (st, events_resp) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/chat/sessions/{parent_chat_id}/events?since_seq=0"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        !events_resp["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["event_type"] == "comms_room_opened"),
        "failed post-redaction validation must not emit a dangling parent /chat jump chip"
    );
}

#[tokio::test]
async fn comms_delta_pruning_per_org_bus_isolation_room_lock_eviction_and_multi_replica_safety() {
    use dispatch_core::{CommsMessageSenderKind, CommsTurnStatus, RoomMessageId};
    use dispatch_server::owner::backend::{
        AppendCommsEventInput, AppendCommsMessageInput, EnqueueCommsTurnInput,
    };
    use dispatch_server::owner::comms_types::CommsStreamEvent;

    let h = setup_comms_harness().await;

    // 1. Completed turns prune persisted `delta_text` rows and evict `room_event_locks`.
    let (st, created) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        Some(json!({
            "title": "Delta And Lock Hygiene Room",
            "participant_agent_ids": [h.lead_a_id, h.ic_a1_id],
            "initial_message": "Ping @ic_a1",
            "mentioned_agent_ids": [h.ic_a1_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();
    let det = wait_until_turns_settled(&h, &room_id).await;
    assert_eq!(det["turns"][0]["status"], "completed");

    let all_persisted = h
        .state
        .owner
        .backend()
        .list_comms_events(&h.org_id, &room_id, 0)
        .await
        .unwrap();
    assert!(
        !all_persisted.iter().any(|e| e.event_type == "delta_text"),
        "completed turn must prune persisted delta_text rows to avoid unbounded growth"
    );
    assert_eq!(
        h.state.comms_runtime.active_room_event_lock_count(),
        0,
        "room_event_locks must evict idle room entries via Weak + RAII pruning"
    );

    // 2. Per-org broadcast isolation: flooding Org A past capacity must NOT lag Org B.
    let org_a = OrgId::new("org_flood_a").unwrap();
    let org_b = OrgId::new("org_quiet_b").unwrap();
    let mut sub_a = h.state.comms_runtime.subscribe_org(&org_a);
    let mut sub_b = h.state.comms_runtime.subscribe_org(&org_b);
    assert_eq!(h.state.comms_runtime.active_org_bus_count(), 2);

    h.state.comms_runtime.publish_event(CommsStreamEvent {
        org_id: org_b.clone(),
        room_id: room_id.clone(),
        seq: Some(1),
        turn_id: None,
        event_type: "room_created".to_string(),
        payload_json: json!({ "marker": "org_b_first" }),
        created_at: Utc::now(),
    });
    for i in 0..3000 {
        h.state.comms_runtime.publish_event(CommsStreamEvent {
            org_id: org_a.clone(),
            room_id: room_id.clone(),
            seq: Some(i),
            turn_id: None,
            event_type: "delta_text".to_string(),
            payload_json: json!({ "delta": "x" }),
            created_at: Utc::now(),
        });
    }
    // Org A lagged, while Org B receives its exact event cleanly without lag!
    assert!(matches!(
        sub_a.recv().await,
        Err(tokio::sync::broadcast::error::RecvError::Lagged(_))
    ));
    let ev_b = sub_b
        .recv()
        .await
        .expect("Org B must never be lagged by Org A's flood");
    assert_eq!(ev_b.payload_json["marker"], "org_b_first");
    drop(sub_a);
    drop(sub_b);
    assert_eq!(
        h.state.comms_runtime.active_org_bus_count(),
        0,
        "dropping org subscribers must prune idle org_buses entries"
    );

    // 3. Multi-replica safety: a fresh DB `running` turn absent from local `active_turns` must
    // NOT be killed by `drain_room_turns` AND when a second `queued` turn also exists in the same
    // room, `release_slot_and_recheck_queued` must exit cleanly without busy-looping.
    let (st, r_rep) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        Some(json!({
            "title": "Multi Replica Safety Room",
            "participant_agent_ids": [h.lead_a_id, h.ic_a1_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let rep_room = RoomId::new(r_rep["room"]["id"].as_str().unwrap()).unwrap();
    let msg_id = RoomMessageId::new("rmsg_replica_test").unwrap();
    let turn_id = RoomTurnId::new("rturn_replica_test").unwrap();
    let queued_turn_id = RoomTurnId::new("rturn_replica_queued_test").unwrap();
    h.state
        .owner
        .backend()
        .append_comms_message_and_enqueue_turns(
            &AppendCommsMessageInput {
                id: msg_id.clone(),
                org_id: h.org_id.clone(),
                room_id: rep_room.clone(),
                sender_kind: CommsMessageSenderKind::Owner,
                sender_agent_id: None,
                turn_id: None,
                content: "Simulate remote replica turn with queued sibling".to_string(),
                mentioned_agent_ids: vec![h.lead_a_id.clone(), h.ic_a1_id.clone()],
                model: None,
                tool_summary_json: None,
                resume_from_owner_input: false,
                expected_escalation_card_id: None,
                require_no_escalation_card: false,
                allow_non_active_for_close: false,
                delivery_events: Vec::new(),
            },
            &[
                EnqueueCommsTurnInput {
                    id: turn_id.clone(),
                    org_id: h.org_id.clone(),
                    room_id: rep_room.clone(),
                    target_agent_id: h.lead_a_id.clone(),
                    triggered_by_message_id: msg_id.clone(),
                },
                EnqueueCommsTurnInput {
                    id: queued_turn_id.clone(),
                    org_id: h.org_id.clone(),
                    room_id: rep_room.clone(),
                    target_agent_id: h.ic_a1_id.clone(),
                    triggered_by_message_id: msg_id,
                },
            ],
        )
        .await
        .unwrap();
    // Claim first turn directly on backend without registering in local `active_turns`
    // (simulating Replica A holding a fresh `Running` turn while `queued_turn_id` is `Queued`).
    let claimed = h
        .state
        .owner
        .backend()
        .claim_next_queued_comms_turn(&h.org_id, &rep_room)
        .await
        .unwrap();
    assert!(matches!(
        claimed,
        dispatch_server::owner::backend::ClaimNextCommsTurnResult::Claimed { .. }
    ));

    // Also append >200 active-turn `delta_text` events + >200 historical non-delta events + a
    // completed-turn `delta_text` event to verify `load_room_detail` never truncates active deltas
    // while bounding non-delta events at 200 and excluding completed-turn deltas.
    let done_msg_id = RoomMessageId::new("rmsg_replica_done_hist").unwrap();
    let done_turn_id = RoomTurnId::new("rturn_replica_done_hist").unwrap();
    h.state
        .owner
        .backend()
        .append_comms_message_and_enqueue_turns(
            &AppendCommsMessageInput {
                id: done_msg_id.clone(),
                org_id: h.org_id.clone(),
                room_id: rep_room.clone(),
                sender_kind: CommsMessageSenderKind::Owner,
                sender_agent_id: None,
                turn_id: None,
                content: "Historical turn seed".to_string(),
                mentioned_agent_ids: vec![h.lead_a_id.clone()],
                model: None,
                tool_summary_json: None,
                resume_from_owner_input: false,
                expected_escalation_card_id: None,
                require_no_escalation_card: false,
                allow_non_active_for_close: false,
                delivery_events: Vec::new(),
            },
            &[EnqueueCommsTurnInput {
                id: done_turn_id.clone(),
                org_id: h.org_id.clone(),
                room_id: rep_room.clone(),
                target_agent_id: h.lead_a_id.clone(),
                triggered_by_message_id: done_msg_id,
            }],
        )
        .await
        .unwrap();
    h.state
        .owner
        .backend()
        .complete_comms_turn(&dispatch_server::owner::backend::CompleteCommsTurnInput {
            org_id: h.org_id.clone(),
            room_id: rep_room.clone(),
            turn_id: done_turn_id.clone(),
            status: CommsTurnStatus::Completed,
            error_message: None,
        })
        .await
        .unwrap();
    h.state
        .owner
        .backend()
        .append_comms_event(&AppendCommsEventInput {
            org_id: h.org_id.clone(),
            room_id: rep_room.clone(),
            turn_id: Some(done_turn_id.clone()),
            event_type: "delta_text".to_string(),
            payload_json: json!({ "turn_id": done_turn_id, "delta": "stale completed delta" }),
        })
        .await
        .unwrap();
    for i in 0..215 {
        h.state
            .owner
            .backend()
            .append_comms_event(&AppendCommsEventInput {
                org_id: h.org_id.clone(),
                room_id: rep_room.clone(),
                turn_id: None,
                event_type: "message_posted".to_string(),
                payload_json: json!({ "idx": i }),
            })
            .await
            .unwrap();
    }
    for i in 0..235 {
        h.state
            .owner
            .backend()
            .append_comms_event(&AppendCommsEventInput {
                org_id: h.org_id.clone(),
                room_id: rep_room.clone(),
                turn_id: Some(turn_id.clone()),
                event_type: "delta_text".to_string(),
                payload_json: json!({ "turn_id": turn_id, "delta": format!("chunk_{i}") }),
            })
            .await
            .unwrap();
    }

    // Wake local drainer (simulating Replica B): must NOT kill Replica A's fresh running turn AND
    // must exit cleanly (releasing `room_slots`) rather than tight-looping on `queued_turn_id`!
    h.state.comms_runtime.ensure_room_worker(
        h.state.owner.clone(),
        h.state.auth.clone(),
        h.state.ai_chat.clone(),
        h.state.chat_runtime.clone(),
        h.state.hosts.clone(),
        h.org_id.clone(),
        rep_room.clone(),
    );
    let slot_released = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if h.state.comms_runtime.active_room_slot_count() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .is_ok();
    assert!(
        slot_released,
        "drain_room_turns must exit cleanly and release its room slot instead of busy-looping when a remote fresh running turn and a queued turn coexist"
    );

    let turns_after_drain = h
        .state
        .owner
        .backend()
        .list_comms_turns(&h.org_id, &rep_room)
        .await
        .unwrap();
    let running_turn = turns_after_drain
        .iter()
        .find(|t| t.id == turn_id)
        .expect("remote running turn exists");
    let queued_turn = turns_after_drain
        .iter()
        .find(|t| t.id == queued_turn_id)
        .expect("queued turn exists");
    assert_eq!(
        running_turn.status,
        CommsTurnStatus::Running,
        "drain_room_turns must not kill a fresh running turn owned by another replica"
    );
    assert_eq!(
        queued_turn.status,
        CommsTurnStatus::Queued,
        "queued sibling turn must stay queued while remote replica holds the running turn"
    );

    // Detail endpoint retains ALL 235 active-turn `delta_text` events un-truncated, bounds
    // historical non-delta events at 200, excludes completed-turn deltas, and orders by `seq ASC`.
    let (st, rep_det) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{rep_room}"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let det_events = rep_det["events"].as_array().unwrap();
    let active_deltas: Vec<&serde_json::Value> = det_events
        .iter()
        .filter(|e| e["event_type"] == "delta_text")
        .collect();
    let non_deltas: Vec<&serde_json::Value> = det_events
        .iter()
        .filter(|e| e["event_type"] != "delta_text")
        .collect();
    assert_eq!(
        active_deltas.len(),
        235,
        "all >200 active-turn delta_text events must be preserved without truncation"
    );
    assert_eq!(active_deltas[0]["payload_json"]["delta"], "chunk_0");
    assert_eq!(active_deltas[234]["payload_json"]["delta"], "chunk_234");
    assert!(
        active_deltas
            .iter()
            .all(|e| e["turn_id"].as_str() == Some(turn_id.as_str())),
        "completed-turn delta_text must remain excluded"
    );
    assert_eq!(
        non_deltas.len(),
        200,
        "historical non-delta events must stay bounded at MAX_ROOM_DETAIL_EVENTS (200)"
    );
    let seqs: Vec<i64> = det_events
        .iter()
        .map(|e| e["seq"].as_i64().unwrap())
        .collect();
    assert!(
        seqs.windows(2).all(|w| w[0] < w[1]),
        "merged room detail events must be strictly ascending by seq"
    );

    // Startup `recover_stale_turns` DOES recover the running turn cleanly, prunes its delta_text,
    // and wakes the worker to drain the queued sibling turn.
    let recovered = h
        .state
        .comms_runtime
        .recover_stale_turns(
            &h.state.owner,
            &h.state.auth,
            &h.state.ai_chat,
            &h.state.chat_runtime,
            &h.state.hosts,
        )
        .await
        .unwrap();
    assert_eq!(recovered, 1);
    let _settled = wait_until_turns_settled(&h, &rep_room).await;
    let turns_after_recover = h
        .state
        .owner
        .backend()
        .list_comms_turns(&h.org_id, &rep_room)
        .await
        .unwrap();
    assert_eq!(
        turns_after_recover
            .iter()
            .find(|t| t.id == turn_id)
            .unwrap()
            .status,
        CommsTurnStatus::Interrupted
    );
    assert_eq!(
        turns_after_recover
            .iter()
            .find(|t| t.id == queued_turn_id)
            .unwrap()
            .status,
        CommsTurnStatus::Completed
    );
    let events_after_recover = h
        .state
        .owner
        .backend()
        .list_comms_events(&h.org_id, &rep_room, 0)
        .await
        .unwrap();
    assert!(
        !events_after_recover
            .iter()
            .any(|e| e.event_type == "delta_text" && e.turn_id.as_ref() == Some(&turn_id)),
        "recovered terminal turn must prune its delta_text rows"
    );
}

#[tokio::test]
async fn remote_running_turn_schedules_deduplicated_lease_expiry_wake_and_auto_drains_queued_turn()
{
    use dispatch_core::{CommsMessageSenderKind, CommsTurnStatus, RoomMessageId};
    use dispatch_server::owner::CommsRuntimeEngine;
    use dispatch_server::owner::backend::{AppendCommsMessageInput, EnqueueCommsTurnInput};

    let h = setup_comms_harness().await;

    let (st, created) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        Some(json!({
            "title": "Remote Lease Expiry Wake Room",
            "participant_agent_ids": [h.lead_a_id, h.ic_a1_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();

    let msg_id = RoomMessageId::new("rmsg_lease_wake_test").unwrap();
    let remote_turn_id = RoomTurnId::new("rturn_lease_remote_running").unwrap();
    let queued_turn_id = RoomTurnId::new("rturn_lease_queued_sibling").unwrap();
    h.state
        .owner
        .backend()
        .append_comms_message_and_enqueue_turns(
            &AppendCommsMessageInput {
                id: msg_id.clone(),
                org_id: h.org_id.clone(),
                room_id: room_id.clone(),
                sender_kind: CommsMessageSenderKind::Owner,
                sender_agent_id: None,
                turn_id: None,
                content: "Simulate crashed peer replica holding a fresh running turn".to_string(),
                mentioned_agent_ids: vec![h.lead_a_id.clone(), h.ic_a1_id.clone()],
                model: None,
                tool_summary_json: None,
                resume_from_owner_input: false,
                expected_escalation_card_id: None,
                require_no_escalation_card: false,
                allow_non_active_for_close: false,
                delivery_events: Vec::new(),
            },
            &[
                EnqueueCommsTurnInput {
                    id: remote_turn_id.clone(),
                    org_id: h.org_id.clone(),
                    room_id: room_id.clone(),
                    target_agent_id: h.lead_a_id.clone(),
                    triggered_by_message_id: msg_id.clone(),
                },
                EnqueueCommsTurnInput {
                    id: queued_turn_id.clone(),
                    org_id: h.org_id.clone(),
                    room_id: room_id.clone(),
                    target_agent_id: h.ic_a1_id.clone(),
                    triggered_by_message_id: msg_id,
                },
            ],
        )
        .await
        .unwrap();

    // Claim the first turn directly on the backend (not in local `active_turns`) to simulate a
    // peer replica that started running `remote_turn_id` and then crashed silently.
    let claimed = h
        .state
        .owner
        .backend()
        .claim_next_queued_comms_turn(&h.org_id, &room_id)
        .await
        .unwrap();
    assert!(matches!(
        claimed,
        dispatch_server::owner::backend::ClaimNextCommsTurnResult::Claimed { .. }
    ));

    // Use a short bounded lease window on this replica so the scheduled one-shot wake fires
    // quickly and deterministically without waiting for the 180s production default.
    let replica_b = CommsRuntimeEngine::new()
        .with_turn_timeout(Duration::from_millis(800))
        .with_orphan_running_grace(Duration::ZERO);

    replica_b.ensure_room_worker(
        h.state.owner.clone(),
        h.state.auth.clone(),
        h.state.ai_chat.clone(),
        h.state.chat_runtime.clone(),
        h.state.hosts.clone(),
        h.org_id.clone(),
        room_id.clone(),
    );

    // Wait for `drain_room_turns` to exit cleanly and register its one-shot lease-expiry wake.
    let wake_scheduled = tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if replica_b.active_room_slot_count() == 0 && replica_b.pending_lease_wake_count() == 1
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .is_ok();
    assert!(
        wake_scheduled,
        "drain_room_turns must exit cleanly and schedule a lease-expiry wake when a remote fresh running turn blocks a queued turn"
    );

    // 1. Deduplication: attempting to schedule an equal-or-later duplicate wake for the same room
    //    must be a no-op and keep exactly one pending wake entry.
    let duplicate_scheduled = replica_b.schedule_lease_expiry_wake(
        h.state.owner.clone(),
        h.state.auth.clone(),
        h.state.ai_chat.clone(),
        h.state.chat_runtime.clone(),
        h.state.hosts.clone(),
        h.org_id.clone(),
        room_id.clone(),
        Duration::from_secs(5),
    );
    assert!(
        !duplicate_scheduled,
        "at most one delayed lease-expiry wake may exist per room at any time"
    );
    assert_eq!(replica_b.pending_lease_wake_count(), 1);

    // While the remote turn is still within its lease, neither turn has been touched yet.
    let turns_before_expiry = h
        .state
        .owner
        .backend()
        .list_comms_turns(&h.org_id, &room_id)
        .await
        .unwrap();
    assert_eq!(
        turns_before_expiry
            .iter()
            .find(|t| t.id == remote_turn_id)
            .unwrap()
            .status,
        CommsTurnStatus::Running
    );
    assert_eq!(
        turns_before_expiry
            .iter()
            .find(|t| t.id == queued_turn_id)
            .unwrap()
            .status,
        CommsTurnStatus::Queued
    );

    // 2. Without sending any new message or calling `recover_stale_turns`, wait for the
    //    scheduled wake to fire automatically once the remote turn's lease expires.
    let auto_recovered = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let turns = h
                .state
                .owner
                .backend()
                .list_comms_turns(&h.org_id, &room_id)
                .await
                .unwrap();
            let remote = turns.iter().find(|t| t.id == remote_turn_id).unwrap();
            let queued = turns.iter().find(|t| t.id == queued_turn_id).unwrap();
            if remote.status == CommsTurnStatus::Failed
                && queued.status == CommsTurnStatus::Completed
                && replica_b.active_room_slot_count() == 0
                && replica_b.pending_lease_wake_count() == 0
            {
                break turns;
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    })
    .await
    .expect("scheduled lease-expiry wake must automatically recover the expired remote running turn, complete the queued sibling turn, and evict its pending wake entry");

    let remote_after = auto_recovered
        .iter()
        .find(|t| t.id == remote_turn_id)
        .unwrap();
    assert_eq!(
        remote_after.error_message.as_deref(),
        Some("Recovered stale running turn")
    );
    assert_eq!(replica_b.pending_lease_wake_count(), 0);
    assert_eq!(replica_b.active_room_slot_count(), 0);

    let messages = h
        .state
        .owner
        .backend()
        .list_comms_messages(&h.org_id, &room_id)
        .await
        .unwrap();
    assert!(
        messages
            .iter()
            .any(|m| m.sender_agent_id.as_ref() == Some(&h.ic_a1_id)),
        "queued sibling agent must execute and post its reply after automatic lease-expiry recovery"
    );
}

#[tokio::test]
async fn silent_empty_turns_fail_with_diagnostics_while_worker_room_actions_complete() {
    use dispatch_core::CommsTurnStatus;
    use dispatch_server::owner::OwnerBackend;
    use dispatch_server::owner::backend::AppendCommsEventInput;
    use std::collections::VecDeque;

    enum ScriptedTurnBehavior {
        FailedToolAndDeclinedPermission,
        DeclinedPermissionOnly,
        SilentEmptyNoTools,
        WorkerPostAction {
            path: String,
            body: Value,
            expected_status: StatusCode,
        },
    }

    struct ScriptedCommsHarness {
        behaviors: Arc<Mutex<VecDeque<ScriptedTurnBehavior>>>,
        router_slot: Arc<Mutex<Option<Router>>>,
    }

    #[async_trait]
    impl HarnessProvider for ScriptedCommsHarness {
        fn runtime_kind(&self) -> RuntimeKind {
            RuntimeKind::Codex
        }

        fn descriptor(&self) -> HarnessProviderDescriptor {
            HarnessProviderDescriptor {
                runtime_kind: RuntimeKind::Codex,
                provider_id: "codex-scripted-empty-turn-mock".to_string(),
                display_name: "Codex Scripted Empty Turn Mock".to_string(),
                configured: true,
                models: vec!["gpt-5.3-codex".to_string()],
                capabilities: HarnessCapabilities {
                    supports_streaming: true,
                    supports_session_resume: false,
                    supports_mcp: true,
                    supports_steer: false,
                    supports_interrupt: true,
                    supports_worktree_edits: false,
                    supports_native_compact: false,
                },
            }
        }

        async fn run_turn(
            &self,
            req: ChatProviderTurnRequest,
            events: mpsc::Sender<ChatTurnEvent>,
        ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
            let behavior = self
                .behaviors
                .lock()
                .unwrap()
                .pop_front()
                .expect("scripted behavior queued for turn");

            match behavior {
                ScriptedTurnBehavior::FailedToolAndDeclinedPermission => {
                    let _ = events
                        .send(ChatTurnEvent::ToolCallStarted {
                            call_id: "call_shell_1".to_string(),
                            tool_name: "run_command".to_string(),
                            summary: Some("ls -la".to_string()),
                        })
                        .await;
                    let _ = events
                        .send(ChatTurnEvent::ApprovalResolved {
                            decision_card_id: None,
                            approved: false,
                            resolution: "declined_read_only".to_string(),
                            reason: Some(
                                "permission request blocked under plan_read_only autonomy"
                                    .to_string(),
                            ),
                        })
                        .await;
                    let _ = events
                        .send(ChatTurnEvent::ToolCallCompleted {
                            call_id: "call_shell_1".to_string(),
                            tool_name: "run_command".to_string(),
                            succeeded: false,
                            summary: Some("ls -la".to_string()),
                        })
                        .await;
                }
                ScriptedTurnBehavior::DeclinedPermissionOnly => {
                    let _ = events
                        .send(ChatTurnEvent::ApprovalResolved {
                            decision_card_id: None,
                            approved: false,
                            resolution: "declined_read_only".to_string(),
                            reason: Some(
                                "approval request blocked under plan_read_only autonomy"
                                    .to_string(),
                            ),
                        })
                        .await;
                }
                ScriptedTurnBehavior::SilentEmptyNoTools => {}
                ScriptedTurnBehavior::WorkerPostAction {
                    path,
                    body,
                    expected_status,
                } => {
                    let bridge = req.mcp_bridge.expect("room turn must carry MCP bridge");
                    let token = bridge.worker_token.expose().to_string();
                    let router = self
                        .router_slot
                        .lock()
                        .unwrap()
                        .clone()
                        .expect("router initialized");
                    let (st, resp) =
                        json_request(&router, Method::POST, &path, &token, Some(body)).await;
                    assert_eq!(
                        st, expected_status,
                        "worker action {path} failed unexpectedly: {resp}"
                    );
                }
            }

            Ok(ChatProviderTurnOutput {
                new_handle: None,
                final_text: None,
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

    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env.insert("DISPATCH_WEB_ORIGIN".into(), WEB_ORIGIN.into());
    let config = Arc::new(ServerConfig::from_map(&env).expect("valid config"));

    let session_store = Arc::new(InMemorySessionStore::new());
    let worker_store = Arc::new(InMemoryWorkerTokenStore::new());
    let now = Utc::now();
    let owner_bearer = format!("{NATIVE_OWNER_TOKEN_PREFIX}comms_empty_turn_owner");
    session_store
        .create(OwnerSession::new(
            "sess_empty_turn_owner".into(),
            hash_native_owner_token(&owner_bearer),
            SessionKind::NativeBearer,
            "owner-empty-turn".into(),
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
    let org_id = OrgId::new("org_empty_turn").unwrap();
    let team_a = TeamId::new("team_empty_a").unwrap();
    let lead_a = AgentId::new("agent_empty_lead").unwrap();
    let ic_a1 = AgentId::new("agent_empty_ic1").unwrap();
    let ic_a2 = AgentId::new("agent_empty_ic2").unwrap();

    backend
        .seed_organization(
            Organization::new(org_id.clone(), "Empty Turn Org", "empty-org").unwrap(),
        )
        .await
        .unwrap();
    backend
        .seed_team(Team::new(team_a.clone(), org_id.clone(), "Alpha", "ALP").unwrap())
        .await
        .unwrap();
    backend
        .seed_agent(
            Agent::new(
                lead_a.clone(),
                org_id.clone(),
                team_a.clone(),
                "Lead Alpha",
                "lead",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    backend
        .seed_agent(
            Agent::new(
                ic_a1.clone(),
                org_id.clone(),
                team_a.clone(),
                "IC Alpha 1",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap()
            .with_manager(lead_a.clone())
            .unwrap(),
        )
        .await
        .unwrap();
    backend
        .seed_agent(
            Agent::new(
                ic_a2.clone(),
                org_id.clone(),
                team_a.clone(),
                "IC Alpha 2",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap()
            .with_manager(lead_a.clone())
            .unwrap(),
        )
        .await
        .unwrap();
    // Designate lead_a as Team Lead so it is authorized to call `invite_to_room`.
    backend
        .mutate_team(
            &org_id,
            &team_a,
            &dispatch_server::owner::backend::TeamMutation {
                name: None,
                lead_agent_id: Some(Some(lead_a.clone())),
            },
        )
        .await
        .unwrap();

    let behaviors: Arc<Mutex<VecDeque<ScriptedTurnBehavior>>> =
        Arc::new(Mutex::new(VecDeque::new()));
    let router_slot: Arc<Mutex<Option<Router>>> = Arc::new(Mutex::new(None));
    let provider = ScriptedCommsHarness {
        behaviors: Arc::clone(&behaviors),
        router_slot: Arc::clone(&router_slot),
    };

    let state = AppState::with_auth(config, auth)
        .with_owner_backend(backend.clone())
        .with_chat_provider(Arc::new(provider));
    let app = build_router(state.clone()).expect("build router");
    *router_slot.lock().unwrap() = Some(app.clone());

    let wait_settled = |room_id: RoomId| {
        let app = app.clone();
        let owner_bearer = owner_bearer.clone();
        async move {
            for _ in 0..80 {
                let (st, detail) = json_request(
                    &app,
                    Method::GET,
                    &format!("/api/v1/comms/rooms/{room_id}"),
                    &owner_bearer,
                    None,
                )
                .await;
                assert_eq!(st, StatusCode::OK);
                if detail["room"]["active_turn_count"].as_u64().unwrap_or(0) == 0 {
                    return detail;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            panic!("room turns did not settle in time");
        }
    };

    // --- Case 1: Failed tool call + declined_read_only with empty text -> Failed ---
    let (st, created) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "Silent Empty Turn Diagnostics Room",
            "participant_agent_ids": [lead_a, ic_a1]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room1_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();

    behaviors
        .lock()
        .unwrap()
        .push_back(ScriptedTurnBehavior::FailedToolAndDeclinedPermission);
    let (st, posted) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room1_id}/messages"),
        &owner_bearer,
        Some(json!({
            "content": "Please inspect status.",
            "mentioned_agent_ids": [ic_a1]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let turn1_id = RoomTurnId::new(posted["enqueued_turns"][0]["id"].as_str().unwrap()).unwrap();
    let _ = wait_settled(room1_id.clone()).await;

    let turns = backend.list_comms_turns(&org_id, &room1_id).await.unwrap();
    let turn1 = turns.iter().find(|t| t.id == turn1_id).unwrap();
    assert_eq!(turn1.status, CommsTurnStatus::Failed);
    let err1 = turn1
        .error_message
        .as_deref()
        .expect("failed silent turn must persist error_message");
    assert!(
        err1.contains("run_command"),
        "error_message must name failed tool: {err1}"
    );
    assert!(
        err1.contains("owner approval"),
        "error_message must explain owner approval policy: {err1}"
    );
    let mut saw_turn1_failed_event = false;
    for _ in 0..80 {
        let events1 = backend
            .list_comms_events(&org_id, &room1_id, 0)
            .await
            .unwrap();
        if events1
            .iter()
            .any(|e| e.event_type == "turn_failed" && e.turn_id.as_ref() == Some(&turn1_id))
        {
            saw_turn1_failed_event = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        saw_turn1_failed_event,
        "failed silent turn must emit persisted turn_failed event"
    );

    // --- Case 2: Declined permission only (no failed tool entry) with empty text -> Failed ---
    behaviors
        .lock()
        .unwrap()
        .push_back(ScriptedTurnBehavior::DeclinedPermissionOnly);
    let (st, posted2) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room1_id}/messages"),
        &owner_bearer,
        Some(json!({
            "content": "Try again.",
            "mentioned_agent_ids": [ic_a1]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let turn2_id = RoomTurnId::new(posted2["enqueued_turns"][0]["id"].as_str().unwrap()).unwrap();
    let _ = wait_settled(room1_id.clone()).await;

    let turns = backend.list_comms_turns(&org_id, &room1_id).await.unwrap();
    let turn2 = turns.iter().find(|t| t.id == turn2_id).unwrap();
    assert_eq!(turn2.status, CommsTurnStatus::Failed);
    let err2 = turn2.error_message.as_deref().unwrap();
    assert!(err2.contains("declined_read_only"), "got: {err2}");
    assert!(err2.contains("owner approval"), "got: {err2}");
    let mut saw_turn2_failed_event = false;
    for _ in 0..80 {
        let events2 = backend
            .list_comms_events(&org_id, &room1_id, 0)
            .await
            .unwrap();
        if events2
            .iter()
            .any(|e| e.event_type == "turn_failed" && e.turn_id.as_ref() == Some(&turn2_id))
        {
            saw_turn2_failed_event = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        saw_turn2_failed_event,
        "declined-permission silent turn must emit persisted turn_failed event"
    );

    // --- Case 3: Silent empty turn with no tools and no room action -> Failed ---
    behaviors
        .lock()
        .unwrap()
        .push_back(ScriptedTurnBehavior::SilentEmptyNoTools);
    let (st, posted3) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room1_id}/messages"),
        &owner_bearer,
        Some(json!({
            "content": "Any update?",
            "mentioned_agent_ids": [ic_a1]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let turn3_id = RoomTurnId::new(posted3["enqueued_turns"][0]["id"].as_str().unwrap()).unwrap();
    let _ = wait_settled(room1_id.clone()).await;

    let turns = backend.list_comms_turns(&org_id, &room1_id).await.unwrap();
    let turn3 = turns.iter().find(|t| t.id == turn3_id).unwrap();
    assert_eq!(turn3.status, CommsTurnStatus::Failed);
    assert_eq!(
        turn3.error_message.as_deref(),
        Some("Agent turn ended without posting a response.")
    );
    let mut saw_turn3_failed_event = false;
    for _ in 0..80 {
        let events3 = backend
            .list_comms_events(&org_id, &room1_id, 0)
            .await
            .unwrap();
        if events3
            .iter()
            .any(|e| e.event_type == "turn_failed" && e.turn_id.as_ref() == Some(&turn3_id))
        {
            saw_turn3_failed_event = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        saw_turn3_failed_event,
        "empty silent turn must emit persisted turn_failed event"
    );

    // --- Case 4a: Worker `invite_to_room` with empty final_text & >200 prior events -> Completed ---
    for i in 0..220 {
        backend
            .append_comms_event(&AppendCommsEventInput {
                org_id: org_id.clone(),
                room_id: room1_id.clone(),
                turn_id: None,
                event_type: "message_posted".to_string(),
                payload_json: json!({ "historical_idx": i }),
            })
            .await
            .unwrap();
    }
    behaviors
        .lock()
        .unwrap()
        .push_back(ScriptedTurnBehavior::WorkerPostAction {
            path: format!("/api/v1/worker/comms/rooms/{room1_id}/invite"),
            body: json!({ "agent_id": ic_a2 }),
            expected_status: StatusCode::CREATED,
        });
    let (st, posted_inv) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room1_id}/messages"),
        &owner_bearer,
        Some(json!({
            "content": "Please invite IC Alpha 2.",
            "mentioned_agent_ids": [lead_a]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let turn_inv_id =
        RoomTurnId::new(posted_inv["enqueued_turns"][0]["id"].as_str().unwrap()).unwrap();
    let _ = wait_settled(room1_id.clone()).await;

    let turns = backend.list_comms_turns(&org_id, &room1_id).await.unwrap();
    let turn_inv = turns.iter().find(|t| t.id == turn_inv_id).unwrap();
    assert_eq!(
        turn_inv.status,
        CommsTurnStatus::Completed,
        "invite_to_room turn with empty final_text must still complete even with >200 historical events"
    );
    assert!(turn_inv.error_message.is_none());
    let events_inv = backend
        .list_comms_events(&org_id, &room1_id, 0)
        .await
        .unwrap();
    assert!(
        events_inv.iter().any(|e| {
            e.event_type == "participant_invited" && e.turn_id.as_ref() == Some(&turn_inv_id)
        }),
        "worker participant_invited event must be attributed to worker.comms_turn_id"
    );

    // --- Case 4b: Worker `escalate_to_owner` with empty final_text -> Completed ---
    behaviors
        .lock()
        .unwrap()
        .push_back(ScriptedTurnBehavior::WorkerPostAction {
            path: format!("/api/v1/worker/comms/rooms/{room1_id}/escalate"),
            body: json!({
                "reason": "Need owner sign-off on rollout window",
                "question": "Approve deployment window?"
            }),
            expected_status: StatusCode::OK,
        });
    let (st, posted_esc) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room1_id}/messages"),
        &owner_bearer,
        Some(json!({
            "content": "Escalate if blocked.",
            "mentioned_agent_ids": [lead_a]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let turn_esc_id =
        RoomTurnId::new(posted_esc["enqueued_turns"][0]["id"].as_str().unwrap()).unwrap();
    let _ = wait_settled(room1_id.clone()).await;

    let turns = backend.list_comms_turns(&org_id, &room1_id).await.unwrap();
    let turn_esc = turns.iter().find(|t| t.id == turn_esc_id).unwrap();
    assert_eq!(turn_esc.status, CommsTurnStatus::Completed);
    assert!(turn_esc.error_message.is_none());
    let events_esc = backend
        .list_comms_events(&org_id, &room1_id, 0)
        .await
        .unwrap();
    assert!(
        events_esc.iter().any(|e| {
            e.event_type == "room_escalated" && e.turn_id.as_ref() == Some(&turn_esc_id)
        }),
        "worker room_escalated event must be attributed to worker.comms_turn_id"
    );

    // --- Case 4c: Worker `close_agent_room` (no summary) with empty final_text -> Completed ---
    let (st, created2) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "Close Action Empty Turn Room",
            "participant_agent_ids": [lead_a, ic_a1]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room2_id = RoomId::new(created2["room"]["id"].as_str().unwrap()).unwrap();

    behaviors
        .lock()
        .unwrap()
        .push_back(ScriptedTurnBehavior::WorkerPostAction {
            path: format!("/api/v1/worker/comms/rooms/{room2_id}/close"),
            body: json!({}),
            expected_status: StatusCode::OK,
        });
    let (st, posted_close) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room2_id}/messages"),
        &owner_bearer,
        Some(json!({
            "content": "Close this room if resolved.",
            "mentioned_agent_ids": [lead_a]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let turn_close_id =
        RoomTurnId::new(posted_close["enqueued_turns"][0]["id"].as_str().unwrap()).unwrap();
    let _ = wait_settled(room2_id.clone()).await;

    let turns2 = backend.list_comms_turns(&org_id, &room2_id).await.unwrap();
    let turn_close = turns2.iter().find(|t| t.id == turn_close_id).unwrap();
    assert_eq!(turn_close.status, CommsTurnStatus::Completed);
    assert!(turn_close.error_message.is_none());
    let events_close = backend
        .list_comms_events(&org_id, &room2_id, 0)
        .await
        .unwrap();
    assert!(
        events_close.iter().any(|e| {
            e.event_type == "room_closed" && e.turn_id.as_ref() == Some(&turn_close_id)
        }),
        "worker room_closed event must be attributed to worker.comms_turn_id"
    );
}

#[tokio::test]
async fn comms_fallback_text_reply_persists_mentions_enqueues_turn_and_enforces_turn_limit() {
    use async_trait::async_trait;
    use dispatch_core::{CommsRoomStatus, CommsTurnStatus};
    use dispatch_server::owner::OwnerBackend;
    use dispatch_server::runtime::chat_provider::{
        ChatProviderError, ChatProviderTurnOutput, ChatProviderTurnRequest, ChatTurnEvent,
        HarnessCapabilities, HarnessProvider, HarnessProviderDescriptor,
    };
    use std::collections::VecDeque;

    struct ScriptedFallbackTextHarness {
        replies: Arc<Mutex<VecDeque<String>>>,
        executed_prompts: Arc<Mutex<Vec<String>>>,
    }

    #[async_trait]
    impl HarnessProvider for ScriptedFallbackTextHarness {
        fn runtime_kind(&self) -> RuntimeKind {
            RuntimeKind::Codex
        }

        fn descriptor(&self) -> HarnessProviderDescriptor {
            HarnessProviderDescriptor {
                runtime_kind: RuntimeKind::Codex,
                provider_id: "codex-fallback-mentions-mock".to_string(),
                display_name: "Codex Fallback Mentions Mock".to_string(),
                configured: true,
                models: vec!["gpt-5.3-codex".to_string()],
                capabilities: HarnessCapabilities {
                    supports_streaming: true,
                    supports_session_resume: false,
                    supports_mcp: true,
                    supports_steer: false,
                    supports_interrupt: true,
                    supports_worktree_edits: false,
                    supports_native_compact: false,
                },
            }
        }

        async fn run_turn(
            &self,
            req: ChatProviderTurnRequest,
            events: mpsc::Sender<ChatTurnEvent>,
        ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
            self.executed_prompts
                .lock()
                .unwrap()
                .push(req.workspace_context.clone());
            let reply = self
                .replies
                .lock()
                .unwrap()
                .pop_front()
                .expect("scripted fallback reply queued");
            let _ = events
                .send(ChatTurnEvent::DeltaText {
                    delta: reply.clone(),
                })
                .await;
            Ok(ChatProviderTurnOutput {
                new_handle: None,
                final_text: Some(reply),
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

    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env.insert("DISPATCH_WEB_ORIGIN".into(), WEB_ORIGIN.into());
    let config = Arc::new(ServerConfig::from_map(&env).expect("valid config"));

    let session_store = Arc::new(InMemorySessionStore::new());
    let worker_store = Arc::new(InMemoryWorkerTokenStore::new());
    let now = Utc::now();
    let owner_bearer = format!("{NATIVE_OWNER_TOKEN_PREFIX}comms_fallback_mentions_owner");
    session_store
        .create(OwnerSession::new(
            "sess_fallback_mentions_owner".into(),
            hash_native_owner_token(&owner_bearer),
            SessionKind::NativeBearer,
            "owner-fallback-mentions".into(),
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
    let org_id = OrgId::new("org_fallback_route").unwrap();
    let team_id = TeamId::new("team_fallback_route").unwrap();
    let lead_id = AgentId::new("agent_lead_eng_fb").unwrap();
    let arch_id = AgentId::new("agent_arch_fb").unwrap();

    backend
        .seed_organization(
            Organization::new(org_id.clone(), "Fallback Route Org", "fallback-route").unwrap(),
        )
        .await
        .unwrap();
    backend
        .seed_team(Team::new(team_id.clone(), org_id.clone(), "Core", "COR").unwrap())
        .await
        .unwrap();
    backend
        .seed_agent(
            Agent::new(
                lead_id.clone(),
                org_id.clone(),
                team_id.clone(),
                "Lead Engineer",
                "lead",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();
    backend
        .seed_agent(
            Agent::new(
                arch_id.clone(),
                org_id.clone(),
                team_id.clone(),
                "Architect",
                "architect",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();

    let replies = Arc::new(Mutex::new(VecDeque::new()));
    let executed_prompts = Arc::new(Mutex::new(Vec::new()));
    let provider = ScriptedFallbackTextHarness {
        replies: Arc::clone(&replies),
        executed_prompts: Arc::clone(&executed_prompts),
    };

    let state = AppState::with_auth(config, auth)
        .with_owner_backend(backend.clone())
        .with_chat_provider(Arc::new(provider));
    let app = build_router(state).expect("build router");

    let wait_settled = |room_id: RoomId| {
        let app = app.clone();
        let owner_bearer = owner_bearer.clone();
        async move {
            for _ in 0..100 {
                let (st, detail) = json_request(
                    &app,
                    Method::GET,
                    &format!("/api/v1/comms/rooms/{room_id}"),
                    &owner_bearer,
                    None,
                )
                .await;
                assert_eq!(st, StatusCode::OK);
                if detail["room"]["active_turn_count"].as_u64().unwrap_or(0) == 0 {
                    return detail;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            panic!("room turns did not settle in time");
        }
    };

    // --- Part A: Fallback plain-text reply with `@Lead Engineer` persists mention and runs Lead Engineer's turn ---
    let (st, created) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "Fallback Mention Routing Room",
            "participant_agent_ids": [lead_id, arch_id],
            "turn_limit": 5
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_a_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();

    {
        let mut q = replies.lock().unwrap();
        q.push_back(
            "@Lead Engineer I recommend Option B for the queue schema. Does that look good?"
                .to_string(),
        );
        q.push_back("Agreed—Option B aligns with our rollout plan. Closing out.".to_string());
    }

    let (st, _posted) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_a_id}/messages"),
        &owner_bearer,
        Some(json!({
            "content": "Architect, please share your recommendation with Lead Engineer.",
            "mentioned_agent_ids": [arch_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    // Wait until both Architect's turn and Lead Engineer's follow-up turn complete.
    let mut detail_a = wait_settled(room_a_id.clone()).await;
    for _ in 0..50 {
        if detail_a["room"]["turn_count"].as_u64().unwrap_or(0) >= 2
            && detail_a["room"]["active_turn_count"].as_u64().unwrap_or(0) == 0
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
        detail_a = wait_settled(room_a_id.clone()).await;
    }

    assert_eq!(detail_a["room"]["status"], "active");
    assert_eq!(detail_a["room"]["turn_count"], 2);

    let messages_a = backend
        .list_comms_messages(&org_id, &room_a_id)
        .await
        .unwrap();
    assert_eq!(
        messages_a.len(),
        3,
        "owner + architect + lead engineer messages"
    );
    let arch_msg = &messages_a[1];
    assert_eq!(arch_msg.sender_agent_id.as_ref(), Some(&arch_id));
    assert_eq!(
        arch_msg.mentioned_agent_ids,
        vec![lead_id.clone()],
        "fallback text reply must persist parsed @Lead Engineer mention"
    );
    let lead_msg = &messages_a[2];
    assert_eq!(lead_msg.sender_agent_id.as_ref(), Some(&lead_id));
    assert!(lead_msg.content.contains("Option B aligns"));

    let turns_a = backend.list_comms_turns(&org_id, &room_a_id).await.unwrap();
    assert_eq!(turns_a.len(), 2);
    assert_eq!(turns_a[0].target_agent_id, arch_id);
    assert_eq!(turns_a[0].status, CommsTurnStatus::Completed);
    assert_eq!(turns_a[1].target_agent_id, lead_id);
    assert_eq!(turns_a[1].triggered_by_message_id, arch_msg.id);
    assert_eq!(turns_a[1].status, CommsTurnStatus::Completed);

    // --- Part B: Fallback plain-text reply at turn_limit auto-pauses with turn limit reached ---
    let (st, created_b) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "Fallback Mention Turn Limit Room",
            "participant_agent_ids": [lead_id, arch_id],
            "turn_limit": 1
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_b_id = RoomId::new(created_b["room"]["id"].as_str().unwrap()).unwrap();

    replies.lock().unwrap().push_back(
        "@Lead Engineer please take a look at this follow-up once the room resumes.".to_string(),
    );

    let (st, _posted_b) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_b_id}/messages"),
        &owner_bearer,
        Some(json!({
            "content": "Architect, kick off the check.",
            "mentioned_agent_ids": [arch_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);

    // Wait for Architect's turn to finish and the worker to auto-pause on Lead Engineer's queued turn.
    let mut paused = false;
    for _ in 0..80 {
        let room_state = backend
            .get_comms_room(&org_id, &room_b_id)
            .await
            .unwrap()
            .unwrap();
        if room_state.status == CommsRoomStatus::Paused {
            paused = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        paused,
        "room must auto-pause when fallback mention enqueues a turn past turn_limit"
    );

    let room_b = backend
        .get_comms_room(&org_id, &room_b_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(room_b.status, CommsRoomStatus::Paused);
    assert_eq!(room_b.turn_count, 1);
    assert!(
        room_b
            .pause_reason
            .as_deref()
            .unwrap_or("")
            .contains("Turn limit reached"),
        "pause_reason must indicate turn limit reached: {:?}",
        room_b.pause_reason
    );

    let messages_b = backend
        .list_comms_messages(&org_id, &room_b_id)
        .await
        .unwrap();
    assert_eq!(messages_b.len(), 2);
    assert_eq!(messages_b[1].mentioned_agent_ids, vec![lead_id.clone()]);

    let turns_b = backend.list_comms_turns(&org_id, &room_b_id).await.unwrap();
    assert_eq!(turns_b.len(), 2);
    assert_eq!(turns_b[0].status, CommsTurnStatus::Completed);
    assert_eq!(turns_b[1].target_agent_id, lead_id);
    assert_eq!(turns_b[1].status, CommsTurnStatus::Queued);

    let mut saw_room_paused_event = false;
    for _ in 0..80 {
        let events_b = backend
            .list_comms_events(&org_id, &room_b_id, 0)
            .await
            .unwrap();
        if events_b.iter().any(|e| e.event_type == "room_paused") {
            saw_room_paused_event = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(
        saw_room_paused_event,
        "room_paused event must be published when fallback mention hits turn_limit"
    );
}

#[tokio::test]
async fn decision_card_resolution_auto_resumes_room_cancels_stale_turns_and_delivers_owner_answer()
{
    use dispatch_core::CommsTurnStatus;

    let h = setup_comms_harness().await;

    // 1. Create a room with Lead A + IC A1 (default turn_limit = 60).
    let (st, created) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        Some(json!({
            "title": "Decision Card Resume Room",
            "participant_agent_ids": [h.lead_a_id, h.ic_a1_id],
            "initial_message": "Kick off design discussion."
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(created["room"]["turn_limit"], 60);
    let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();
    let init_msg_id =
        dispatch_core::RoomMessageId::new(created["messages"][0]["id"].as_str().unwrap()).unwrap();

    // Seed a stale Queued turn for IC A1 before escalating so we verify escalation atomically
    // cancels pending queued turns.
    h.state
        .owner
        .backend()
        .enqueue_comms_turns(&[dispatch_server::owner::backend::EnqueueCommsTurnInput {
            id: RoomTurnId::new("rturn_stale_before_escalate").unwrap(),
            org_id: h.org_id.clone(),
            room_id: room_id.clone(),
            target_agent_id: h.ic_a1_id.clone(),
            triggered_by_message_id: init_msg_id,
        }])
        .await
        .unwrap();

    // 2. Lead A escalates to owner -> room transitions to `needs_owner_input`, stale queued turn
    //    is atomically cancelled, and a Decision Inbox card is created.
    let (st, esc) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/escalate"),
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "reason": "Need owner decision on API pagination design",
            "question": "Should we use cursor pagination or offset pagination?"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(esc["room"]["status"], "needs_owner_input");
    let card_1_id = esc["escalation_card_id"]
        .as_str()
        .expect("escalation card must be created")
        .to_string();

    let turns_after_esc = h
        .state
        .owner
        .backend()
        .list_comms_turns(&h.org_id, &room_id)
        .await
        .unwrap();
    let stale_turn = turns_after_esc
        .iter()
        .find(|t| t.id.as_str() == "rturn_stale_before_escalate")
        .expect("stale turn record must exist");
    assert_eq!(stale_turn.status, CommsTurnStatus::Cancelled);
    assert_eq!(
        stale_turn.error_message.as_deref(),
        Some("Cancelled because room escalated to owner")
    );

    // 3. Owner resolves Decision Card #1 via `POST /api/v1/inbox/{card_id}/resolve` with an answer.
    let owner_answer_1 = "Use opaque cursor pagination with a max page size of 100.";
    let (st, resolved_1) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/inbox/{card_1_id}/resolve"),
        &h.owner_bearer,
        Some(json!({
            "action": "accept",
            "note": owner_answer_1
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "resolve failed: {resolved_1}");
    assert_eq!(
        resolved_1["comms_room_delivered"],
        json!(true),
        "comms escalation card resolution must report comms_room_delivered = true"
    );

    // Wait for the auto-enqueued escalating agent turn to execute and settle.
    let settled_1 = wait_until_turns_settled(&h, &room_id).await;
    assert_eq!(settled_1["room"]["status"], "active");
    assert!(
        settled_1["room"]["pause_reason"].is_null(),
        "pause_reason must be cleared after decision card resolution"
    );
    assert!(
        settled_1["room"]["escalation_card_id"].is_null(),
        "escalation_card_id must be cleared after decision card resolution"
    );
    assert_eq!(settled_1["room"]["turn_count"], 1);

    let messages_1 = settled_1["messages"].as_array().unwrap();
    let owner_msg_1 = messages_1
        .iter()
        .find(|m| {
            m["sender_kind"] == "owner"
                && m["content"]
                    .as_str()
                    .is_some_and(|c| c.contains(owner_answer_1))
        })
        .expect("Owner message with exact Decision Card answer must be persisted");
    assert_eq!(
        owner_msg_1["mentioned_agent_ids"],
        json!([h.lead_a_id.as_str()])
    );

    let events_1 = settled_1["events"].as_array().unwrap();
    assert!(
        events_1.iter().any(|e| e["event_type"] == "room_resumed"),
        "room_resumed event must be emitted"
    );

    // Verify Lead A actually executed a turn and received the owner's answer in its prompt/history!
    {
        let recorded = h.recorded_turns.lock().unwrap();
        assert_eq!(recorded.len(), 1);
        assert_eq!(recorded[0].agent_id, h.lead_a_id);
        assert!(
            recorded[0].prompt.contains(owner_answer_1),
            "escalating agent prompt must include owner's answer: {}",
            recorded[0].prompt
        );
        assert!(
            recorded[0]
                .history
                .iter()
                .any(|(sender, body)| sender == "Owner" && body.contains(owner_answer_1)),
            "escalating agent history must include Owner message"
        );
    }

    // 4. Second escalation with explicit options resolved via `choose_alternative` + note.
    let (st, esc_2) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/escalate"),
        &h.tokens[&h.ic_a1_id],
        Some(json!({
            "reason": "Need owner choice on rollout strategy",
            "question": "Which rollout plan should we follow?",
            "options": ["Canary 10% then 100%", "Blue-green cutover"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(esc_2["room"]["status"], "needs_owner_input");
    let card_2_id = esc_2["escalation_card_id"]
        .as_str()
        .expect("second escalation card must be created")
        .to_string();

    let owner_note_2 = "Keep rollback scripts ready before cutover.";
    let (st, resolved_2) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/inbox/{card_2_id}/resolve"),
        &h.owner_bearer,
        Some(json!({
            "action": "choose_alternative",
            "selected_option": "Blue-green cutover",
            "note": owner_note_2
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "resolve 2 failed: {resolved_2}");
    assert_eq!(
        resolved_2["comms_room_delivered"],
        json!(true),
        "second comms escalation card resolution must report comms_room_delivered = true"
    );

    let settled_2 = wait_until_turns_settled(&h, &room_id).await;
    assert_eq!(settled_2["room"]["status"], "active");
    assert!(settled_2["room"]["pause_reason"].is_null());
    assert!(settled_2["room"]["escalation_card_id"].is_null());
    assert_eq!(settled_2["room"]["turn_count"], 2);

    let owner_msg_2 = settled_2["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| {
            m["sender_kind"] == "owner"
                && m["content"]
                    .as_str()
                    .is_some_and(|c| c.contains("Blue-green cutover") && c.contains(owner_note_2))
        })
        .expect("Owner message must preserve both chosen option and note");
    assert_eq!(
        owner_msg_2["mentioned_agent_ids"],
        json!([h.ic_a1_id.as_str()])
    );

    {
        let recorded = h.recorded_turns.lock().unwrap();
        assert_eq!(recorded.len(), 2);
        assert_eq!(recorded[1].agent_id, h.ic_a1_id);
        assert!(recorded[1].prompt.contains("Blue-green cutover"));
        assert!(recorded[1].prompt.contains(owner_note_2));
    }
}

#[tokio::test]
async fn stale_decision_card_resolution_does_not_clobber_newer_active_escalation() {
    use dispatch_core::{CommsMessageSenderKind, DecisionCardId, RoomMessageId};
    use dispatch_server::owner::backend::AppendCommsMessageInput;

    let h = setup_comms_harness().await;

    // 1. Create a room with Lead A + IC A1.
    let (st, created) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        Some(json!({
            "title": "Stale Escalation Guard Room",
            "participant_agent_ids": [h.lead_a_id, h.ic_a1_id],
            "initial_message": "Start discussion."
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();

    // 2. Lead A escalates -> card A created, room is `needs_owner_input` with `escalation_card_id = card_a`.
    let (st, esc_a) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/escalate"),
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "reason": "First escalation question",
            "question": "Question A?"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let card_a_id_str = esc_a["escalation_card_id"]
        .as_str()
        .expect("card A must be created")
        .to_string();
    let card_a_id = DecisionCardId::new(card_a_id_str.clone()).unwrap();

    // 3. Owner resumes the room directly via `/continue` without resolving card A, then IC A1
    //    re-escalates to a newer card B.
    let (st, continued) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/continue"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "continue failed: {continued}");
    assert_eq!(continued["room"]["status"], "active");

    let (st, esc_b) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/escalate"),
        &h.tokens[&h.ic_a1_id],
        Some(json!({
            "reason": "Second active escalation question",
            "question": "Question B?"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let card_b_id_str = esc_b["escalation_card_id"]
        .as_str()
        .expect("card B must be created")
        .to_string();
    assert_ne!(card_a_id_str, card_b_id_str);

    // 4. Atomic backend guard: attempting `append_comms_message_and_enqueue_turns` with
    //    `resume_from_owner_input: true` and `expected_escalation_card_id: Some(card_a_id)` MUST
    //    fail with Conflict and preserve card B.
    let atomic_res = h
        .state
        .owner
        .backend()
        .append_comms_message_and_enqueue_turns(
            &AppendCommsMessageInput {
                id: RoomMessageId::new("rmsg_stale_race_check").unwrap(),
                org_id: h.org_id.clone(),
                room_id: room_id.clone(),
                sender_kind: CommsMessageSenderKind::Owner,
                sender_agent_id: None,
                turn_id: None,
                content: "Stale answer A".to_string(),
                mentioned_agent_ids: Vec::new(),
                model: None,
                tool_summary_json: None,
                resume_from_owner_input: true,
                expected_escalation_card_id: Some(card_a_id),
                require_no_escalation_card: false,
                allow_non_active_for_close: false,
                delivery_events: Vec::new(),
            },
            &[],
        )
        .await;
    assert!(
        matches!(
            atomic_res,
            Err(dispatch_server::owner::OwnerError::Conflict(_))
        ),
        "mismatched expected_escalation_card_id must return Conflict atomically: {atomic_res:?}"
    );

    // 5. Resolving stale card A via HTTP succeeds on the inbox card, reports
    //    `comms_room_delivered: true` (cleanly skipped), and MUST NOT overwrite card B, resume
    //    the room, or inject card A's answer into the room.
    let (st, resolved_a) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/inbox/{card_a_id_str}/resolve"),
        &h.owner_bearer,
        Some(json!({
            "action": "accept",
            "note": "Stale answer to card A"
        })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "resolve stale card A failed: {resolved_a}"
    );
    assert_eq!(resolved_a["comms_room_delivered"], json!(true));

    let (st, detail_after_a) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{room_id}"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        detail_after_a["room"]["status"], "needs_owner_input",
        "resolving stale card A must NOT resume a room escalated to card B"
    );
    assert_eq!(
        detail_after_a["room"]["escalation_card_id"].as_str(),
        Some(card_b_id_str.as_str()),
        "resolving stale card A must NOT overwrite newer active escalation card B"
    );
    assert!(
        !detail_after_a["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["content"]
                .as_str()
                .is_some_and(|c| c.contains("Stale answer to card A"))),
        "stale card A resolution must not be posted into room while escalated to card B"
    );
    assert_eq!(
        h.recorded_turns.lock().unwrap().len(),
        0,
        "stale card A resolution must not enqueue or run any turn"
    );

    // 6. Resolving the actual active card B DOES resume the room and deliver card B's answer.
    let (st, resolved_b) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/inbox/{card_b_id_str}/resolve"),
        &h.owner_bearer,
        Some(json!({
            "action": "accept",
            "note": "Fresh answer to card B"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "resolve card B failed: {resolved_b}");
    assert_eq!(resolved_b["comms_room_delivered"], json!(true));

    let settled = wait_until_turns_settled(&h, &room_id).await;
    assert_eq!(settled["room"]["status"], "active");
    assert!(settled["room"]["escalation_card_id"].is_null());
    assert!(
        settled["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["content"]
                .as_str()
                .is_some_and(|c| c.contains("Fresh answer to card B"))),
        "active card B answer must be delivered to the room"
    );
}

#[tokio::test]
async fn escalation_preserves_long_multi_item_question_and_300_char_option() {
    let h = setup_comms_harness().await;

    let (st, created) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        Some(json!({
            "title": "Long Escalation Preservation Room",
            "participant_agent_ids": [h.lead_a_id, h.ic_a1_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();

    // Build a ~2,000-char multi-item question and a ~300-char option with unmistakable end markers.
    let mut long_question = String::from("Please confirm the following architectural details:\n");
    for i in 1..=25 {
        long_question.push_str(&format!(
            "{i}. Confirm retention window, retry backoff, and schema migration steps for component_{i:02}.\n"
        ));
    }
    long_question.push_str("FINAL_QUESTION_SENTINEL_UNTRUNCATED");
    assert!(
        long_question.chars().count() > 2000 && long_question.chars().count() < 4000,
        "test question length was {}",
        long_question.chars().count()
    );

    let long_option = format!(
        "Option A: Adopt phased dual-write migration across all regional shards with automated shadow read comparison, strict schema version checks, zero-downtime fallback switches, and explicit operator verification checkpoints before cutting over primary write traffic — {}",
        "FINAL_OPTION_SENTINEL_UNTRUNCATED"
    );
    assert!(
        long_option.chars().count() > 280 && long_option.chars().count() < 400,
        "test option length was {}",
        long_option.chars().count()
    );

    let (st, esc) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/escalate"),
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "reason": long_question,
            "question": long_question,
            "options": [long_option, "Option B: Single maintenance window cutover"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "escalate failed: {esc}");
    let card_id_raw = esc["escalation_card_id"]
        .as_str()
        .expect("escalation card must be created");
    let card_id = dispatch_core::DecisionCardId::new(card_id_raw).unwrap();
    assert_eq!(
        esc["room"]["pause_reason"].as_str(),
        Some(long_question.as_str()),
        "room pause_reason must preserve full 2,000+ char reason without truncation"
    );

    // Verify persisted DecisionCardKind preserves the full 2,000+ char question and 300+ char option.
    let persisted_record = h
        .state
        .owner
        .backend()
        .get_decision_card_record(&h.org_id, &card_id)
        .await
        .unwrap()
        .expect("escalation decision card record must be persisted");
    match persisted_record.card.kind() {
        dispatch_core::DecisionCardKind::ClarificationQuestion { question, options } => {
            assert_eq!(
                question,
                &long_question,
                "escalation question must not be truncated mid-word (len={})",
                question.len()
            );
            assert!(question.contains("FINAL_QUESTION_SENTINEL_UNTRUNCATED"));
            assert_eq!(
                options.first().map(String::as_str),
                Some(long_option.as_str())
            );
            assert!(
                options[0].contains("FINAL_OPTION_SENTINEL_UNTRUNCATED"),
                "300-char option must not be truncated mid-word"
            );
        }
        other => panic!("expected ClarificationQuestion card, got {other:?}"),
    }

    // Verify /api/v1/inbox JSON also exposes the full untruncated reason (`why_you`) and option.
    let (st, inbox) =
        json_request(&h.app, Method::GET, "/api/v1/inbox", &h.owner_bearer, None).await;
    assert_eq!(st, StatusCode::OK);
    let card = inbox["cards"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"] == card_id_raw)
        .expect("escalation card must exist in inbox");
    assert_eq!(card["why_you"].as_str(), Some(long_question.as_str()));
    let persisted_options = card["options"]
        .as_array()
        .expect("card options must be present");
    assert_eq!(persisted_options[0].as_str(), Some(long_option.as_str()));
    assert!(
        persisted_options[0]
            .as_str()
            .unwrap()
            .contains("FINAL_OPTION_SENTINEL_UNTRUNCATED"),
        "300-char option must not be truncated mid-word in inbox API"
    );
}

#[tokio::test]
async fn queued_turn_deduplication_skips_duplicate_queued_turns_but_queues_followup_while_running()
{
    use dispatch_core::CommsTurnStatus;
    use dispatch_server::owner::OwnerBackend;
    use tokio::sync::Notify;

    struct GatedCommsHarness {
        started: Arc<Notify>,
        release: Arc<Notify>,
        call_count: Arc<std::sync::atomic::AtomicUsize>,
        recorded_agents: Arc<Mutex<Vec<AgentId>>>,
    }

    #[async_trait]
    impl HarnessProvider for GatedCommsHarness {
        fn runtime_kind(&self) -> RuntimeKind {
            RuntimeKind::Codex
        }

        fn descriptor(&self) -> HarnessProviderDescriptor {
            HarnessProviderDescriptor {
                runtime_kind: RuntimeKind::Codex,
                provider_id: "codex-gated-dedup".to_string(),
                display_name: "Codex Gated Dedup".to_string(),
                configured: true,
                models: vec!["gpt-5.3-codex".to_string()],
                capabilities: HarnessCapabilities {
                    supports_streaming: true,
                    supports_session_resume: false,
                    supports_mcp: true,
                    supports_steer: false,
                    supports_interrupt: true,
                    supports_worktree_edits: false,
                    supports_native_compact: false,
                },
            }
        }

        async fn run_turn(
            &self,
            req: ChatProviderTurnRequest,
            events: mpsc::Sender<ChatTurnEvent>,
        ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
            let idx = self
                .call_count
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            self.recorded_agents.lock().unwrap().push(req.agent_id);
            if idx == 0 {
                // Hold the very first turn in `Running` until the test posts duplicate mentions.
                self.started.notify_one();
                self.release.notified().await;
            }
            let reply = format!("Turn {idx} completed cleanly.");
            let _ = events
                .send(ChatTurnEvent::DeltaText {
                    delta: reply.clone(),
                })
                .await;
            Ok(ChatProviderTurnOutput {
                new_handle: None,
                final_text: Some(reply),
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
            self.release.notify_waiters();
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

    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env.insert("DISPATCH_WEB_ORIGIN".into(), WEB_ORIGIN.into());
    let config = Arc::new(ServerConfig::from_map(&env).expect("valid config"));

    let session_store = Arc::new(InMemorySessionStore::new());
    let worker_store = Arc::new(InMemoryWorkerTokenStore::new());
    let now = Utc::now();

    let owner_bearer = format!("{NATIVE_OWNER_TOKEN_PREFIX}comms_dedup_owner_001");
    session_store
        .create(OwnerSession::new(
            "sess_comms_dedup".into(),
            hash_native_owner_token(&owner_bearer),
            SessionKind::NativeBearer,
            "owner-dedup-1".into(),
            Some("owner@example.com".into()),
            Some("Workspace Owner".into()),
            None,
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
    let org_id = OrgId::new("org_dedup").unwrap();
    let team_id = TeamId::new("team_dedup").unwrap();
    backend
        .seed_organization(Organization::new(org_id.clone(), "Dedup Org", "dedup-org").unwrap())
        .await
        .unwrap();
    backend
        .seed_team(Team::new(team_id.clone(), org_id.clone(), "Core", "COR").unwrap())
        .await
        .unwrap();

    let arch_id = AgentId::new("agent_architect").unwrap();
    let lead_id = AgentId::new("agent_lead").unwrap();
    for (aid, name, role) in [
        (&arch_id, "Architect", "architect"),
        (&lead_id, "Lead Engineer", "lead"),
    ] {
        backend
            .seed_agent(
                Agent::new(
                    aid.clone(),
                    org_id.clone(),
                    team_id.clone(),
                    name,
                    role,
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .await
            .unwrap();
    }

    let started = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let recorded_agents = Arc::new(Mutex::new(Vec::new()));
    let provider = Arc::new(GatedCommsHarness {
        started: Arc::clone(&started),
        release: Arc::clone(&release),
        call_count: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        recorded_agents: Arc::clone(&recorded_agents),
    });

    let state = AppState::with_auth(config, auth)
        .with_owner_backend(backend.clone())
        .with_chat_provider(provider);
    let app = build_router(state).expect("build router");

    // 1. Create room with Lead Engineer + Architect, mentioning Lead Engineer to hold the room slot.
    let (st, created) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "Dedup Verification Room",
            "participant_agent_ids": [lead_id, arch_id],
            "initial_message": "@Lead Engineer start investigating.",
            "mentioned_agent_ids": [lead_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();

    // Wait until Lead Engineer's turn is actively Running inside the gated harness.
    tokio::time::timeout(Duration::from_secs(5), started.notified())
        .await
        .expect("Lead Engineer turn must start running");

    // 2. Post TWO messages both mentioning `@Architect` while Lead Engineer holds the room slot.
    let (st, post_1) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/messages"),
        &owner_bearer,
        Some(json!({
            "content": "@Architect please review part 1.",
            "mentioned_agent_ids": [arch_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(
        post_1["enqueued_turns"].as_array().unwrap().len(),
        1,
        "first mention of Architect must enqueue 1 queued turn"
    );

    let (st, post_2) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/messages"),
        &owner_bearer,
        Some(json!({
            "content": "@Architect also review part 2.",
            "mentioned_agent_ids": [arch_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(
        post_2["enqueued_turns"].as_array().unwrap().len(),
        0,
        "second mention of Architect while already Queued must be deduplicated"
    );

    // 3. While Lead Engineer is `Running` (and has NO `Queued` turn), mentioning Lead Engineer
    //    MUST still enqueue 1 follow-up turn; a second mention of Lead Engineer is deduplicated.
    let (st, post_3) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/messages"),
        &owner_bearer,
        Some(json!({
            "content": "@Lead Engineer check this extra context when done.",
            "mentioned_agent_ids": [lead_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(
        post_3["enqueued_turns"].as_array().unwrap().len(),
        1,
        "mentioning a Running agent with no Queued turn must enqueue 1 follow-up turn"
    );

    let (st, post_4) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/messages"),
        &owner_bearer,
        Some(json!({
            "content": "@Lead Engineer one more note.",
            "mentioned_agent_ids": [lead_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(
        post_4["enqueued_turns"].as_array().unwrap().len(),
        0,
        "second follow-up mention of Lead Engineer while already Queued must be deduplicated"
    );

    // Verify durable turn queue contains exactly 1 Running (Lead) + 1 Queued (Architect) + 1 Queued (Lead).
    let turns_mid = backend.list_comms_turns(&org_id, &room_id).await.unwrap();
    let queued_arch = turns_mid
        .iter()
        .filter(|t| t.status == CommsTurnStatus::Queued && t.target_agent_id == arch_id)
        .count();
    let queued_lead = turns_mid
        .iter()
        .filter(|t| t.status == CommsTurnStatus::Queued && t.target_agent_id == lead_id)
        .count();
    let running_lead = turns_mid
        .iter()
        .filter(|t| t.status == CommsTurnStatus::Running && t.target_agent_id == lead_id)
        .count();
    assert_eq!(running_lead, 1);
    assert_eq!(queued_arch, 1, "Architect must have exactly 1 Queued turn");
    assert_eq!(
        queued_lead, 1,
        "Lead Engineer must have exactly 1 Queued follow-up turn"
    );

    // 4. Release the Running turn and verify all 3 distinct turns execute and `turn_count == 3`
    //    (not 5!), proving remaining turn budget was not double-charged.
    release.notify_waiters();

    for _ in 0..100 {
        let turns = backend.list_comms_turns(&org_id, &room_id).await.unwrap();
        if turns.len() == 3 && turns.iter().all(|t| t.status == CommsTurnStatus::Completed) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let final_room = backend
        .get_comms_room(&org_id, &room_id)
        .await
        .unwrap()
        .unwrap();
    let final_turns = backend.list_comms_turns(&org_id, &room_id).await.unwrap();
    assert_eq!(final_turns.len(), 3);
    assert!(
        final_turns
            .iter()
            .all(|t| t.status == CommsTurnStatus::Completed)
    );
    assert_eq!(
        final_room.turn_count, 3,
        "deduplicated mentions must not double-charge turn_count"
    );
    assert_eq!(
        *recorded_agents.lock().unwrap(),
        vec![lead_id.clone(), arch_id, lead_id],
        "turns must execute in FIFO order: initial Lead, single Architect, single Lead follow-up"
    );
}

#[tokio::test]
async fn room_defaults_use_60_turn_limit_and_3_mentions() {
    let h = setup_comms_harness().await;

    let (st, created) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        Some(json!({
            "title": "Defaults Check Room",
            "participant_agent_ids": [h.lead_a_id, h.ic_a1_id, h.ic_a2_id, h.lead_b_id],
            "initial_message": "Ping three participants at once.",
            "mentioned_agent_ids": [h.lead_a_id, h.ic_a1_id, h.ic_a2_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    assert_eq!(created["room"]["turn_limit"], DEFAULT_COMMS_ROOM_TURN_LIMIT);
    assert_eq!(created["room"]["turn_limit"], 60);
    assert_eq!(
        created["messages"][0]["mentioned_agent_ids"]
            .as_array()
            .unwrap()
            .len(),
        3
    );

    let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();
    let settled = wait_until_turns_settled(&h, &room_id).await;
    assert_eq!(settled["room"]["turn_count"], 3);
    assert_eq!(settled["room"]["turn_limit"], 60);
}

#[tokio::test]
async fn paused_escalation_at_max_turn_limit_and_manual_pause_return_delivery_blocked() {
    use dispatch_core::{
        COMMS_ROOM_CONTINUE_TURN_INCREMENT, CommsRoomKind, CommsRoomStatus,
        MAX_COMMS_ROOM_TURN_LIMIT,
    };
    use dispatch_server::owner::backend::{
        CommsParticipantRecord, CommsRoomRecord, NewCommsRoomInput,
    };

    let h = setup_comms_harness().await;

    // -----------------------------------------------------------------------
    // 1. Manually paused room (no escalation_card_id) MUST return
    //    `comms_room_delivered: false` rather than a clean skip.
    // -----------------------------------------------------------------------
    let (st, created) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        Some(json!({
            "title": "Manual Pause Delivery Blocked Room",
            "participant_agent_ids": [h.lead_a_id, h.ic_a1_id],
            "initial_message": "Begin discussion."
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let manual_room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();

    let (st, esc) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{manual_room_id}/escalate"),
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "reason": "Need owner direction",
            "question": "Which option should we choose?"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let manual_card_id = esc["escalation_card_id"].as_str().unwrap().to_string();

    // Owner continues (clearing escalation_card_id) then manually pauses the room.
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{manual_room_id}/continue"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, paused_manual) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{manual_room_id}/pause"),
        &h.owner_bearer,
        Some(json!({ "reason": "Holding room manually" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(paused_manual["room"]["status"], "paused");
    assert!(paused_manual["room"]["escalation_card_id"].is_null());

    // Resolving the card must report `comms_room_delivered: false` so the UI warns the owner.
    let (st, resolved_manual) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/inbox/{manual_card_id}/resolve"),
        &h.owner_bearer,
        Some(json!({
            "action": "accept",
            "note": "Proceed with option A"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "resolve failed: {resolved_manual}");
    assert_eq!(
        resolved_manual["comms_room_delivered"],
        json!(false),
        "manually paused room without matching escalation card must report comms_room_delivered = false"
    );

    let (st, detail_manual) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{manual_room_id}"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(detail_manual["room"]["status"], "paused");
    assert!(
        !detail_manual["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["content"]
                .as_str()
                .is_some_and(|c| c.contains("Proceed with option A"))),
        "blocked delivery must not append message to manually paused room"
    );

    // -----------------------------------------------------------------------
    // 2. Paused escalation room already at MAX_COMMS_ROOM_TURN_LIMIT MUST
    //    return `comms_room_delivered: false` and remain paused.
    // -----------------------------------------------------------------------
    let now = Utc::now();
    let max_room_id = RoomId::new("room_paused_at_max_limit").unwrap();
    h.state
        .owner
        .backend()
        .create_comms_room(&NewCommsRoomInput {
            room: CommsRoomRecord {
                id: max_room_id.clone(),
                org_id: h.org_id.clone(),
                title: "Max Limit Escalation Room".to_string(),
                topic: "Testing max turn limit".to_string(),
                kind: CommsRoomKind::IntraTeam,
                status: CommsRoomStatus::Active,
                pause_reason: None,
                created_by_agent_id: None,
                created_by_owner: true,
                parent_chat_session_id: None,
                product_id: None,
                project_id: None,
                ticket_id: None,
                turn_count: MAX_COMMS_ROOM_TURN_LIMIT,
                turn_limit: MAX_COMMS_ROOM_TURN_LIMIT,
                escalation_card_id: None,
                created_at: now,
                updated_at: now,
                closed_at: None,
            },
            participants: vec![
                CommsParticipantRecord {
                    room_id: max_room_id.clone(),
                    agent_id: h.lead_a_id.clone(),
                    org_id: h.org_id.clone(),
                    invited_by_agent_id: None,
                    invited_by_owner: true,
                    joined_at: now,
                },
                CommsParticipantRecord {
                    room_id: max_room_id.clone(),
                    agent_id: h.ic_a1_id.clone(),
                    org_id: h.org_id.clone(),
                    invited_by_agent_id: None,
                    invited_by_owner: true,
                    joined_at: now,
                },
            ],
        })
        .await
        .expect("seed max-limit room");

    let (st, esc_max) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{max_room_id}/escalate"),
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "reason": "Escalated at max turn limit",
            "question": "Can we wrap up?"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "escalate max room failed: {esc_max}");
    let max_card_id = esc_max["escalation_card_id"].as_str().unwrap().to_string();

    // Pause while preserving `escalation_card_id = Some(max_card_id)`.
    let (st, paused_max) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{max_room_id}/pause"),
        &h.owner_bearer,
        Some(json!({ "reason": "Turn limit reached" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(paused_max["room"]["status"], "paused");
    assert_eq!(
        paused_max["room"]["escalation_card_id"].as_str(),
        Some(max_card_id.as_str())
    );

    let (st, resolved_max) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/inbox/{max_card_id}/resolve"),
        &h.owner_bearer,
        Some(json!({
            "action": "accept",
            "note": "Yes, wrap up"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        resolved_max["comms_room_delivered"],
        json!(false),
        "paused escalation room at MAX_COMMS_ROOM_TURN_LIMIT must report comms_room_delivered = false"
    );

    let max_room_after = h
        .state
        .owner
        .backend()
        .get_comms_room(&h.org_id, &max_room_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(max_room_after.status, CommsRoomStatus::Paused);
    assert_eq!(max_room_after.turn_limit, MAX_COMMS_ROOM_TURN_LIMIT);
    assert_eq!(
        max_room_after
            .escalation_card_id
            .as_ref()
            .map(|id| id.as_str()),
        Some(max_card_id.as_str())
    );

    // -----------------------------------------------------------------------
    // 3. Positive counterpart: Paused escalation room below MAX_COMMS_ROOM_TURN_LIMIT
    //    atomically extends turn_limit, resumes, and delivers the answer.
    // -----------------------------------------------------------------------
    let extendable_room_id = RoomId::new("room_paused_extendable_card").unwrap();
    h.state
        .owner
        .backend()
        .create_comms_room(&NewCommsRoomInput {
            room: CommsRoomRecord {
                id: extendable_room_id.clone(),
                org_id: h.org_id.clone(),
                title: "Extendable Paused Escalation Room".to_string(),
                topic: "Testing atomic paused resume".to_string(),
                kind: CommsRoomKind::IntraTeam,
                status: CommsRoomStatus::Active,
                pause_reason: None,
                created_by_agent_id: None,
                created_by_owner: true,
                parent_chat_session_id: None,
                product_id: None,
                project_id: None,
                ticket_id: None,
                turn_count: 10,
                turn_limit: 10,
                escalation_card_id: None,
                created_at: now,
                updated_at: now,
                closed_at: None,
            },
            participants: vec![CommsParticipantRecord {
                room_id: extendable_room_id.clone(),
                agent_id: h.lead_a_id.clone(),
                org_id: h.org_id.clone(),
                invited_by_agent_id: None,
                invited_by_owner: true,
                joined_at: now,
            }],
        })
        .await
        .expect("seed extendable room");

    let (st, esc_ext) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{extendable_room_id}/escalate"),
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "reason": "Need owner sign-off",
            "question": "Approve extension?"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let ext_card_id = esc_ext["escalation_card_id"].as_str().unwrap().to_string();

    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{extendable_room_id}/pause"),
        &h.owner_bearer,
        Some(json!({ "reason": "Turn limit reached" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, resolved_ext) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/inbox/{ext_card_id}/resolve"),
        &h.owner_bearer,
        Some(json!({
            "action": "accept",
            "note": "Approved, please continue"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(resolved_ext["comms_room_delivered"], json!(true));

    let settled_ext = wait_until_turns_settled(&h, &extendable_room_id).await;
    assert_eq!(settled_ext["room"]["status"], "active");
    assert_eq!(
        settled_ext["room"]["turn_limit"],
        10 + COMMS_ROOM_CONTINUE_TURN_INCREMENT
    );
    assert!(settled_ext["room"]["escalation_card_id"].is_null());
    assert!(settled_ext["messages"].as_array().unwrap().iter().any(|m| {
        m["content"]
            .as_str()
            .is_some_and(|c| c.contains("Approved, please continue"))
    }));
}

#[tokio::test]
async fn stale_card_a_on_paused_room_reescalated_to_card_b_does_not_clobber_card_b() {
    use dispatch_core::{CommsMessageSenderKind, DecisionCardId, RoomMessageId};
    use dispatch_server::owner::backend::{
        AppendCommsMessageInput, COMMS_ERR_ESCALATION_CARD_MISMATCH,
    };

    let h = setup_comms_harness().await;

    let (st, created) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        Some(json!({
            "title": "Paused Stale Escalation Guard Room",
            "participant_agent_ids": [h.lead_a_id, h.ic_a1_id],
            "initial_message": "Start discussion."
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();

    // 1. Lead A escalates -> card A.
    let (st, esc_a) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/escalate"),
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "reason": "Escalation A",
            "question": "Question A?"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let card_a_str = esc_a["escalation_card_id"].as_str().unwrap().to_string();
    let card_a_id = DecisionCardId::new(card_a_str.clone()).unwrap();

    // 2. Owner continues, IC A1 re-escalates -> card B, then room is paused (keeping card B).
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/continue"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, esc_b) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/escalate"),
        &h.tokens[&h.ic_a1_id],
        Some(json!({
            "reason": "Escalation B",
            "question": "Question B?"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let card_b_str = esc_b["escalation_card_id"].as_str().unwrap().to_string();
    assert_ne!(card_a_str, card_b_str);

    let (st, paused_b) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/pause"),
        &h.owner_bearer,
        Some(json!({ "reason": "Paused while card B pending" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(paused_b["room"]["status"], "paused");
    assert_eq!(
        paused_b["room"]["escalation_card_id"].as_str(),
        Some(card_b_str.as_str())
    );

    // 3. Atomic backend check: `append_comms_message_and_enqueue_turns` with stale card A on a
    //    Paused room holding card B MUST reject with COMMS_ERR_ESCALATION_CARD_MISMATCH under lock.
    let atomic_err = h
        .state
        .owner
        .backend()
        .append_comms_message_and_enqueue_turns(
            &AppendCommsMessageInput {
                id: RoomMessageId::new("rmsg_paused_stale_a").unwrap(),
                org_id: h.org_id.clone(),
                room_id: room_id.clone(),
                sender_kind: CommsMessageSenderKind::Owner,
                sender_agent_id: None,
                turn_id: None,
                content: "Stale answer A on paused room".to_string(),
                mentioned_agent_ids: Vec::new(),
                model: None,
                tool_summary_json: None,
                resume_from_owner_input: true,
                expected_escalation_card_id: Some(card_a_id),
                require_no_escalation_card: false,
                allow_non_active_for_close: false,
                delivery_events: Vec::new(),
            },
            &[],
        )
        .await
        .expect_err("stale card A must be rejected atomically on paused room with card B");
    assert!(
        matches!(
            atomic_err,
            dispatch_server::owner::OwnerError::Conflict(msg)
                if msg == COMMS_ERR_ESCALATION_CARD_MISMATCH
        ),
        "expected COMMS_ERR_ESCALATION_CARD_MISMATCH, got: {atomic_err:?}"
    );

    // 4. Resolving stale card A via HTTP cleanly skips (`comms_room_delivered: true`) and leaves
    //    the room Paused with card B intact.
    let (st, resolved_a) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/inbox/{card_a_str}/resolve"),
        &h.owner_bearer,
        Some(json!({
            "action": "accept",
            "note": "Stale answer A"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(resolved_a["comms_room_delivered"], json!(true));

    let (st, detail_after_a) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{room_id}"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(detail_after_a["room"]["status"], "paused");
    assert_eq!(
        detail_after_a["room"]["escalation_card_id"].as_str(),
        Some(card_b_str.as_str())
    );
    assert_eq!(h.recorded_turns.lock().unwrap().len(), 0);

    // 5. Resolving matching card B atomically resumes the Paused room and delivers answer B.
    let (st, resolved_b) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/inbox/{card_b_str}/resolve"),
        &h.owner_bearer,
        Some(json!({
            "action": "accept",
            "note": "Fresh answer B"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(resolved_b["comms_room_delivered"], json!(true));

    let settled = wait_until_turns_settled(&h, &room_id).await;
    assert_eq!(settled["room"]["status"], "active");
    assert!(settled["room"]["escalation_card_id"].is_null());
    assert!(settled["messages"].as_array().unwrap().iter().any(|m| {
        m["content"]
            .as_str()
            .is_some_and(|c| c.contains("Fresh answer B"))
    }));
}

#[tokio::test]
async fn append_comms_message_retry_with_same_message_id_is_idempotent() {
    use dispatch_core::{CommsMessageSenderKind, DecisionCardId, RoomMessageId, RoomTurnId};
    use dispatch_server::owner::backend::{AppendCommsMessageInput, EnqueueCommsTurnInput};

    let h = setup_comms_harness().await;

    let (st, created) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        Some(json!({
            "title": "Idempotent Retry Room",
            "participant_agent_ids": [h.lead_a_id, h.ic_a1_id],
            "initial_message": "Initial note."
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();

    let (st, esc) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/escalate"),
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "reason": "Need decision",
            "question": "Ship now?"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let card_id = DecisionCardId::new(esc["escalation_card_id"].as_str().unwrap()).unwrap();

    let msg_id = RoomMessageId::new("rmsg_idempotent_retry_01").unwrap();
    let input = AppendCommsMessageInput {
        id: msg_id.clone(),
        org_id: h.org_id.clone(),
        room_id: room_id.clone(),
        sender_kind: CommsMessageSenderKind::Owner,
        sender_agent_id: None,
        turn_id: None,
        content: "Owner resolution answer".to_string(),
        mentioned_agent_ids: vec![h.lead_a_id.clone()],
        model: None,
        tool_summary_json: None,
        resume_from_owner_input: true,
        expected_escalation_card_id: Some(card_id),
        require_no_escalation_card: false,
        allow_non_active_for_close: false,
        delivery_events: Vec::new(),
    };

    let turn_1 = EnqueueCommsTurnInput {
        id: RoomTurnId::new("rturn_idempotent_1").unwrap(),
        org_id: h.org_id.clone(),
        room_id: room_id.clone(),
        target_agent_id: h.lead_a_id.clone(),
        triggered_by_message_id: msg_id.clone(),
    };
    let first = h
        .state
        .owner
        .backend()
        .append_comms_message_and_enqueue_turns(&input, &[turn_1])
        .await
        .expect("first delivery must succeed");
    assert!(!first.already_existed);
    assert!(first.resumed_from_owner_input);
    assert_eq!(first.enqueued_turns.len(), 1);

    // Retry with the exact same `message_id` (as happens after a transient commit-ack drop).
    let turn_2 = EnqueueCommsTurnInput {
        id: RoomTurnId::new("rturn_idempotent_2").unwrap(),
        org_id: h.org_id.clone(),
        room_id: room_id.clone(),
        target_agent_id: h.ic_a1_id.clone(),
        triggered_by_message_id: msg_id.clone(),
    };
    let retry = h
        .state
        .owner
        .backend()
        .append_comms_message_and_enqueue_turns(&input, std::slice::from_ref(&turn_2))
        .await
        .expect("retry with same message_id must succeed idempotently");
    assert!(retry.already_existed);
    assert!(!retry.resumed_from_owner_input);
    assert!(retry.enqueued_turns.is_empty());
    assert_eq!(retry.message.id, first.message.id);
    assert_eq!(retry.message.seq, first.message.seq);

    // Even if the room was subsequently paused before the retry landed, the idempotent lookup
    // still recognizes the already-persisted message without error or duplicate insert.
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/pause"),
        &h.owner_bearer,
        Some(json!({ "reason": "Paused after commit" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let retry_after_pause = h
        .state
        .owner
        .backend()
        .append_comms_message_and_enqueue_turns(&input, &[turn_2])
        .await
        .expect("retry after subsequent pause must still return existing message idempotently");
    assert!(retry_after_pause.already_existed);
    assert_eq!(retry_after_pause.message.id, first.message.id);

    let messages = h
        .state
        .owner
        .backend()
        .list_comms_messages(&h.org_id, &room_id)
        .await
        .unwrap();
    let matching_count = messages.iter().filter(|m| m.id == msg_id).count();
    assert_eq!(matching_count, 1, "retry must not insert a duplicate row");

    let turns = h
        .state
        .owner
        .backend()
        .list_comms_turns(&h.org_id, &room_id)
        .await
        .unwrap();
    assert_eq!(
        turns.len(),
        1,
        "idempotent retry must not enqueue additional turns"
    );
}

#[tokio::test]
async fn multi_replica_persisted_room_action_event_completes_empty_turn_cleanly() {
    use dispatch_core::CommsTurnStatus;
    use dispatch_server::owner::OwnerBackend;
    use dispatch_server::owner::backend::AppendCommsEventInput;
    use std::collections::VecDeque;

    enum ReplicaTurnScript {
        PersistMatchingInviteEvent,
        PersistUnrelatedInviteEvent,
    }

    struct ReplicaFallbackHarness {
        backend: Arc<InMemoryOwnerBackend>,
        org_id: OrgId,
        room_slot: Arc<Mutex<Option<RoomId>>>,
        scripts: Arc<Mutex<VecDeque<ReplicaTurnScript>>>,
    }

    #[async_trait]
    impl HarnessProvider for ReplicaFallbackHarness {
        fn runtime_kind(&self) -> RuntimeKind {
            RuntimeKind::Codex
        }

        fn descriptor(&self) -> HarnessProviderDescriptor {
            HarnessProviderDescriptor {
                runtime_kind: RuntimeKind::Codex,
                provider_id: "codex-replica-fallback-mock".to_string(),
                display_name: "Codex Replica Fallback Mock".to_string(),
                configured: true,
                models: vec!["gpt-5.3-codex".to_string()],
                capabilities: HarnessCapabilities {
                    supports_streaming: true,
                    supports_session_resume: false,
                    supports_mcp: true,
                    supports_steer: false,
                    supports_interrupt: true,
                    supports_worktree_edits: false,
                    supports_native_compact: false,
                },
            }
        }

        async fn run_turn(
            &self,
            _req: ChatProviderTurnRequest,
            _events: mpsc::Sender<ChatTurnEvent>,
        ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
            let room_id = self.room_slot.lock().unwrap().clone().expect("room_id set");
            let script = self
                .scripts
                .lock()
                .unwrap()
                .pop_front()
                .expect("script queued");

            let running_turn_id = self
                .backend
                .list_comms_turns(&self.org_id, &room_id)
                .await
                .unwrap()
                .into_iter()
                .find(|t| t.status == CommsTurnStatus::Running)
                .expect("running turn must exist during run_turn")
                .id;

            // Simulate a worker MCP invite handled on ANOTHER server replica: persist the
            // `participant_invited` event directly into the shared backend WITHOUT touching the
            // local replica's in-process `performed_room_action` AtomicBool.
            let event_turn_id = match script {
                ReplicaTurnScript::PersistMatchingInviteEvent => Some(running_turn_id),
                ReplicaTurnScript::PersistUnrelatedInviteEvent => None,
            };
            self.backend
                .append_comms_event(&AppendCommsEventInput {
                    org_id: self.org_id.clone(),
                    room_id,
                    turn_id: event_turn_id,
                    event_type: "participant_invited".to_string(),
                    payload_json: json!({ "invited_by_replica": "remote-replica-2" }),
                })
                .await
                .expect("append persisted participant_invited event");

            Ok(ChatProviderTurnOutput {
                new_handle: None,
                final_text: None,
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

    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env.insert("DISPATCH_WEB_ORIGIN".into(), WEB_ORIGIN.into());
    let config = Arc::new(ServerConfig::from_map(&env).expect("valid config"));

    let session_store = Arc::new(InMemorySessionStore::new());
    let worker_store = Arc::new(InMemoryWorkerTokenStore::new());
    let now = Utc::now();

    let owner_bearer = format!("{NATIVE_OWNER_TOKEN_PREFIX}comms_replica_owner_001");
    session_store
        .create(OwnerSession::new(
            "sess_comms_replica".into(),
            hash_native_owner_token(&owner_bearer),
            SessionKind::NativeBearer,
            "owner-replica-1".into(),
            Some("owner@example.com".into()),
            Some("Workspace Owner".into()),
            None,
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
    let org_id = OrgId::new("org_replica_fallback").unwrap();

    let backend = Arc::new(InMemoryOwnerBackend::new());
    backend
        .seed_organization(
            Organization::new(org_id.clone(), "Replica Fallback Org", "replica-fallback").unwrap(),
        )
        .await
        .unwrap();
    let team_id = TeamId::new("team_replica").unwrap();
    backend
        .seed_team(Team::new(team_id.clone(), org_id.clone(), "Core", "COR").unwrap())
        .await
        .unwrap();
    let lead_id = AgentId::new("agent_replica_lead").unwrap();
    backend
        .seed_agent(
            Agent::new(
                lead_id.clone(),
                org_id.clone(),
                team_id.clone(),
                "Replica Lead",
                "lead",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();

    let room_slot = Arc::new(Mutex::new(None));
    let scripts = Arc::new(Mutex::new(VecDeque::from([
        ReplicaTurnScript::PersistMatchingInviteEvent,
        ReplicaTurnScript::PersistUnrelatedInviteEvent,
    ])));
    let provider = Arc::new(ReplicaFallbackHarness {
        backend: Arc::clone(&backend),
        org_id: org_id.clone(),
        room_slot: Arc::clone(&room_slot),
        scripts,
    });

    let state = AppState::with_auth(config, auth)
        .with_owner_backend(backend.clone())
        .with_chat_provider(provider);
    let app = build_router(state).expect("build router");

    // Create room without initial mentions so we can populate `room_slot` before the first turn.
    let (st, created) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "Replica Fallback Room",
            "participant_agent_ids": [lead_id],
            "initial_message": "Opening room."
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();
    *room_slot.lock().unwrap() = Some(room_id.clone());

    // Turn 1: remote replica persists `participant_invited` with matching `turn_id` -> Completed!
    let (st, post_1) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/messages"),
        &owner_bearer,
        Some(json!({
            "content": "@Replica Lead invite collaborator.",
            "mentioned_agent_ids": [lead_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let turn_1_id = post_1["enqueued_turns"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();

    for _ in 0..100 {
        let turns = backend.list_comms_turns(&org_id, &room_id).await.unwrap();
        if turns.iter().any(|t| {
            t.id.as_str() == turn_1_id
                && !matches!(t.status, CommsTurnStatus::Queued | CommsTurnStatus::Running)
        }) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let turns_after_1 = backend.list_comms_turns(&org_id, &room_id).await.unwrap();
    let t1 = turns_after_1
        .iter()
        .find(|t| t.id.as_str() == turn_1_id)
        .unwrap();
    assert_eq!(
        t1.status,
        CommsTurnStatus::Completed,
        "persisted participant_invited event matching turn_id must complete turn cleanly even without local AtomicBool: {t1:?}"
    );

    // Turn 2: persisted `participant_invited` has `turn_id: None` (unrelated) -> still fails closed!
    let (st, post_2) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/messages"),
        &owner_bearer,
        Some(json!({
            "content": "@Replica Lead silent turn.",
            "mentioned_agent_ids": [lead_id]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let turn_2_id = post_2["enqueued_turns"][0]["id"]
        .as_str()
        .unwrap()
        .to_string();

    for _ in 0..100 {
        let turns = backend.list_comms_turns(&org_id, &room_id).await.unwrap();
        if turns.iter().any(|t| {
            t.id.as_str() == turn_2_id
                && !matches!(t.status, CommsTurnStatus::Queued | CommsTurnStatus::Running)
        }) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let turns_after_2 = backend.list_comms_turns(&org_id, &room_id).await.unwrap();
    let t2 = turns_after_2
        .iter()
        .find(|t| t.id.as_str() == turn_2_id)
        .unwrap();
    assert_eq!(
        t2.status,
        CommsTurnStatus::Failed,
        "unrelated participant_invited event with turn_id == None must NOT suppress fail-closed detection: {t2:?}"
    );

    // Verify targeted backend check ignores delta_text and matches room-action events by turn_id.
    backend
        .append_comms_event(&AppendCommsEventInput {
            org_id: org_id.clone(),
            room_id: room_id.clone(),
            turn_id: Some(t2.id.clone()),
            event_type: "delta_text".to_string(),
            payload_json: json!({ "delta": "streamed chunk" }),
        })
        .await
        .unwrap();
    assert!(
        backend
            .has_comms_turn_room_action_event(&org_id, &room_id, &t1.id)
            .await
            .unwrap(),
        "turn 1 persisted participant_invited must return true"
    );
    assert!(
        !backend
            .has_comms_turn_room_action_event(&org_id, &room_id, &t2.id)
            .await
            .unwrap(),
        "turn 2 with only delta_text (and unrelated None-turn invite) must return false"
    );
}

#[tokio::test]
async fn needs_owner_input_at_turn_limit_extends_or_blocks_at_max_on_card_resolution() {
    use dispatch_core::{
        COMMS_ROOM_CONTINUE_TURN_INCREMENT, CommsRoomKind, CommsRoomStatus,
        MAX_COMMS_ROOM_TURN_LIMIT,
    };
    use dispatch_server::owner::backend::{
        CommsParticipantRecord, CommsRoomRecord, NewCommsRoomInput,
    };

    let h = setup_comms_harness().await;
    let now = Utc::now();

    // -----------------------------------------------------------------------
    // 1. NeedsOwnerInput room at `turn_count == turn_limit < MAX_COMMS_ROOM_TURN_LIMIT`:
    //    resolving the escalation card MUST extend `turn_limit` so the follow-up turn
    //    actually runs instead of immediately auto-pausing on `TurnLimitReached`.
    // -----------------------------------------------------------------------
    let ext_room_id = RoomId::new("room_needs_input_at_limit_ext").unwrap();
    h.state
        .owner
        .backend()
        .create_comms_room(&NewCommsRoomInput {
            room: CommsRoomRecord {
                id: ext_room_id.clone(),
                org_id: h.org_id.clone(),
                title: "Needs Owner Input At Limit".to_string(),
                topic: "Testing turn limit extension on NeedsOwnerInput resume".to_string(),
                kind: CommsRoomKind::IntraTeam,
                status: CommsRoomStatus::Active,
                pause_reason: None,
                created_by_agent_id: None,
                created_by_owner: true,
                parent_chat_session_id: None,
                product_id: None,
                project_id: None,
                ticket_id: None,
                turn_count: 10,
                turn_limit: 10,
                escalation_card_id: None,
                created_at: now,
                updated_at: now,
                closed_at: None,
            },
            participants: vec![CommsParticipantRecord {
                room_id: ext_room_id.clone(),
                agent_id: h.lead_a_id.clone(),
                org_id: h.org_id.clone(),
                invited_by_agent_id: None,
                invited_by_owner: true,
                joined_at: now,
            }],
        })
        .await
        .expect("seed needs_owner_input room at limit");

    let (st, esc_ext) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{ext_room_id}/escalate"),
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "reason": "Escalated on final turn of budget",
            "question": "Should we proceed?"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "escalate failed: {esc_ext}");
    assert_eq!(esc_ext["room"]["status"], "needs_owner_input");
    let ext_card_id = esc_ext["escalation_card_id"].as_str().unwrap().to_string();

    let (st, resolved_ext) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/inbox/{ext_card_id}/resolve"),
        &h.owner_bearer,
        Some(json!({
            "action": "accept",
            "note": "Proceed with next step"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "resolve failed: {resolved_ext}");
    assert_eq!(resolved_ext["comms_room_delivered"], json!(true));

    let settled_ext = wait_until_turns_settled(&h, &ext_room_id).await;
    assert_eq!(
        settled_ext["room"]["status"], "active",
        "room must remain active instead of auto-pausing on TurnLimitReached: {settled_ext}"
    );
    assert_eq!(
        settled_ext["room"]["turn_limit"],
        10 + COMMS_ROOM_CONTINUE_TURN_INCREMENT
    );
    assert_eq!(
        settled_ext["room"]["turn_count"], 11,
        "follow-up turn must actually execute and increment turn_count past the previous limit"
    );
    assert!(settled_ext["room"]["escalation_card_id"].is_null());
    assert!(
        !h.recorded_turns.lock().unwrap().is_empty(),
        "follow-up agent turn must have executed"
    );

    // -----------------------------------------------------------------------
    // 2. NeedsOwnerInput room already at `turn_count == turn_limit == MAX_COMMS_ROOM_TURN_LIMIT`:
    //    resolving the escalation card MUST return `comms_room_delivered: false` and leave the
    //    room in `needs_owner_input` with its escalation card intact.
    // -----------------------------------------------------------------------
    let max_room_id = RoomId::new("room_needs_input_at_max_limit").unwrap();
    h.state
        .owner
        .backend()
        .create_comms_room(&NewCommsRoomInput {
            room: CommsRoomRecord {
                id: max_room_id.clone(),
                org_id: h.org_id.clone(),
                title: "Needs Owner Input At Max Limit".to_string(),
                topic: "Testing max ceiling on NeedsOwnerInput resume".to_string(),
                kind: CommsRoomKind::IntraTeam,
                status: CommsRoomStatus::Active,
                pause_reason: None,
                created_by_agent_id: None,
                created_by_owner: true,
                parent_chat_session_id: None,
                product_id: None,
                project_id: None,
                ticket_id: None,
                turn_count: MAX_COMMS_ROOM_TURN_LIMIT,
                turn_limit: MAX_COMMS_ROOM_TURN_LIMIT,
                escalation_card_id: None,
                created_at: now,
                updated_at: now,
                closed_at: None,
            },
            participants: vec![CommsParticipantRecord {
                room_id: max_room_id.clone(),
                agent_id: h.lead_a_id.clone(),
                org_id: h.org_id.clone(),
                invited_by_agent_id: None,
                invited_by_owner: true,
                joined_at: now,
            }],
        })
        .await
        .expect("seed needs_owner_input room at max limit");

    let (st, esc_max) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{max_room_id}/escalate"),
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "reason": "Escalated at max ceiling",
            "question": "Wrap up?"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "escalate max failed: {esc_max}");
    assert_eq!(esc_max["room"]["status"], "needs_owner_input");
    let max_card_id = esc_max["escalation_card_id"].as_str().unwrap().to_string();

    let (st, resolved_max) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/inbox/{max_card_id}/resolve"),
        &h.owner_bearer,
        Some(json!({
            "action": "accept",
            "note": "Try to continue past hard cap"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "resolve max failed: {resolved_max}");
    assert_eq!(
        resolved_max["comms_room_delivered"],
        json!(false),
        "needs_owner_input room already at MAX_COMMS_ROOM_TURN_LIMIT must return comms_room_delivered = false"
    );

    let max_room_after = h
        .state
        .owner
        .backend()
        .get_comms_room(&h.org_id, &max_room_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(max_room_after.status, CommsRoomStatus::NeedsOwnerInput);
    assert_eq!(max_room_after.turn_limit, MAX_COMMS_ROOM_TURN_LIMIT);
    assert_eq!(
        max_room_after
            .escalation_card_id
            .as_ref()
            .map(|id| id.as_str()),
        Some(max_card_id.as_str())
    );
}

#[tokio::test]
async fn comms_room_approval_bridge_supports_inline_inbox_and_fail_closed_resolution() {
    use dispatch_core::{ActionType, CommsTurnStatus, DecisionCardId};
    use dispatch_server::owner::backend::OwnerBackend;
    use dispatch_server::runtime::{ChatApprovalDecision, ChatApprovalRequest};
    use std::collections::VecDeque;

    #[derive(Clone)]
    enum ApprovalTurnScript {
        RequestAction { action: ActionType, summary: String },
    }

    struct ApprovalScriptedHarness {
        scripts: Arc<Mutex<VecDeque<ApprovalTurnScript>>>,
    }

    #[async_trait]
    impl HarnessProvider for ApprovalScriptedHarness {
        fn runtime_kind(&self) -> RuntimeKind {
            RuntimeKind::Codex
        }

        fn descriptor(&self) -> HarnessProviderDescriptor {
            HarnessProviderDescriptor {
                runtime_kind: RuntimeKind::Codex,
                provider_id: "codex-approval-scripted".to_string(),
                display_name: "Codex Approval Scripted".to_string(),
                configured: true,
                models: vec!["gpt-5.3-codex".to_string()],
                capabilities: HarnessCapabilities {
                    supports_streaming: true,
                    supports_session_resume: false,
                    supports_mcp: true,
                    supports_steer: false,
                    supports_interrupt: true,
                    supports_worktree_edits: false,
                    supports_native_compact: false,
                },
            }
        }

        async fn run_turn(
            &self,
            req: ChatProviderTurnRequest,
            events: mpsc::Sender<ChatTurnEvent>,
        ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
            let script = self
                .scripts
                .lock()
                .unwrap()
                .pop_front()
                .expect("scripted approval turn queued");
            match script {
                ApprovalTurnScript::RequestAction { action, summary } => {
                    assert_eq!(req.effective_autonomy, ChatAutonomyMode::ApprovalRequired);
                    let bridge = req
                        .approval_bridge
                        .as_ref()
                        .expect("comms turn must wire CommsRoomApprovalBridge");
                    let reply = match bridge
                        .request_approval(ChatApprovalRequest {
                            action,
                            summary,
                            repository: req.repository.clone(),
                        })
                        .await
                    {
                        None => "Action blocked fail-closed; escalating to owner.".to_string(),
                        Some(mut pending) => match pending.receiver_mut().await {
                            Ok(ChatApprovalDecision::Approved { .. }) => {
                                let _ = pending.take_waiter();
                                "Approval granted; proceeding with work.".to_string()
                            }
                            Ok(ChatApprovalDecision::Rejected { reason, .. }) => {
                                let _ = pending.take_waiter();
                                format!(
                                    "Approval rejected ({}); standing down.",
                                    reason.unwrap_or_else(|| "no reason".to_string())
                                )
                            }
                            Err(_) => {
                                let _ = pending.take_waiter();
                                "Approval channel closed.".to_string()
                            }
                        },
                    };
                    let _ = events
                        .send(ChatTurnEvent::DeltaText {
                            delta: reply.clone(),
                        })
                        .await;
                    Ok(ChatProviderTurnOutput {
                        new_handle: None,
                        model: Some("gpt-5.3-codex".to_string()),
                        final_text: Some(reply),
                        interrupted: false,
                    })
                }
            }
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

    async fn build_env(
        with_product: bool,
        scripts: Arc<Mutex<VecDeque<ApprovalTurnScript>>>,
    ) -> (
        Router,
        Arc<InMemoryOwnerBackend>,
        OrgId,
        AgentId,
        AgentId,
        String,
        Option<ProductId>,
    ) {
        let mut env = HashMap::new();
        env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
        env.insert("DISPATCH_WEB_ORIGIN".into(), WEB_ORIGIN.into());
        let config = Arc::new(ServerConfig::from_map(&env).expect("valid config"));

        let session_store = Arc::new(InMemorySessionStore::new());
        let worker_store = Arc::new(InMemoryWorkerTokenStore::new());
        let now = Utc::now();
        let owner_secret = format!("{NATIVE_OWNER_TOKEN_PREFIX}appr_owner_secret");
        session_store
            .create(OwnerSession::new(
                "sess_appr_owner".into(),
                hash_native_owner_token(&owner_secret),
                SessionKind::NativeBearer,
                "owner-appr".into(),
                Some("owner@example.com".into()),
                Some("Owner".into()),
                None,
                now,
                now + ChronoDuration::hours(1),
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
        let org_id = OrgId::new("org_appr_bridge").unwrap();
        backend
            .seed_organization(
                Organization::new(org_id.clone(), "Approval Org", "approval-org").unwrap(),
            )
            .await
            .unwrap();
        let prod_id = if with_product {
            let pid = ProductId::new("prod_appr_1").unwrap();
            backend
                .seed_product_policy(ProductPolicy::new(
                    org_id.clone(),
                    pid.clone(),
                    PolicyScope::new(
                        [RepoIdentifier::parse("acme/core").unwrap()],
                        [TargetEnvironment::development()],
                        [
                            ActionType::ReadRepo,
                            ActionType::RunTests,
                            ActionType::PushCode,
                        ],
                    )
                    .unwrap(),
                ))
                .await;
            Some(pid)
        } else {
            None
        };

        let team_id = TeamId::new("team_appr").unwrap();
        backend
            .seed_team(Team::new(team_id.clone(), org_id.clone(), "Platform", "PLT").unwrap())
            .await
            .unwrap();
        let a1 = AgentId::new("agent_appr_1").unwrap();
        let a2 = AgentId::new("agent_appr_2").unwrap();
        for (aid, name) in [(&a1, "Lead"), (&a2, "Builder")] {
            backend
                .seed_agent(
                    Agent::new(
                        aid.clone(),
                        org_id.clone(),
                        team_id.clone(),
                        name,
                        "engineer",
                        RuntimeKind::Codex,
                    )
                    .unwrap(),
                )
                .await
                .unwrap();
        }

        let state = AppState::with_auth(config, auth)
            .with_owner_backend(backend.clone())
            .with_chat_provider(Arc::new(ApprovalScriptedHarness { scripts }));
        let app = build_router(state).expect("build router");
        (app, backend, org_id, a1, a2, owner_secret, prod_id)
    }

    async fn wait_for_approval_requested(
        backend: &InMemoryOwnerBackend,
        org_id: &OrgId,
        room_id: &RoomId,
        after_seq: i64,
    ) -> (i64, DecisionCardId, bool) {
        for _ in 0..100 {
            let events = backend
                .list_comms_events(org_id, room_id, after_seq)
                .await
                .unwrap();
            if let Some(ev) = events.iter().find(|e| e.event_type == "approval_requested") {
                let cid = DecisionCardId::new(
                    ev.payload_json["decision_card_id"]
                        .as_str()
                        .expect("decision_card_id string"),
                )
                .unwrap();
                let backed = ev.payload_json["backed_by_inbox"]
                    .as_bool()
                    .expect("backed_by_inbox bool");
                return (ev.seq, cid, backed);
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("timed out waiting for approval_requested event");
    }

    async fn wait_for_turn_completed(
        backend: &InMemoryOwnerBackend,
        org_id: &OrgId,
        room_id: &RoomId,
        turn_id: &RoomTurnId,
    ) {
        for _ in 0..100 {
            let turns = backend.list_comms_turns(org_id, room_id).await.unwrap();
            if turns
                .iter()
                .any(|t| t.id == *turn_id && t.status == CommsTurnStatus::Completed)
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        panic!("timed out waiting for turn {turn_id} to complete");
    }

    // --- Part 1: Inbox-backed room approvals (inline Approve, inline Reject, Inbox Accept, Fail-Closed) ---
    let scripts = Arc::new(Mutex::new(VecDeque::new()));
    let (app, backend, org_id, a1, a2, owner_bearer, prod_id) =
        build_env(true, Arc::clone(&scripts)).await;

    let (st, created) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "Approval Gated Room",
            "participant_agent_ids": [a1, a2],
            "product_id": prod_id.unwrap().as_str(),
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();

    // 1a. Inline APPROVE via `POST /api/v1/comms/rooms/{room_id}/approvals/{card_id}/resolve`.
    scripts
        .lock()
        .unwrap()
        .push_back(ApprovalTurnScript::RequestAction {
            action: ActionType::RunTests,
            summary: "Run cargo test -p dispatch-core".to_string(),
        });
    let (st, posted) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/messages"),
        &owner_bearer,
        Some(json!({
            "content": "Please run the test suite.",
            "mentioned_agent_ids": [a2]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let turn1_id = RoomTurnId::new(posted["enqueued_turns"][0]["id"].as_str().unwrap()).unwrap();
    let (req_seq_1, card1_id, backed_1) =
        wait_for_approval_requested(&backend, &org_id, &room_id, 0).await;
    assert!(
        backed_1,
        "product-scoped room approval must be backed_by_inbox"
    );

    // Room list and room detail must immediately project `pending_approval_count == 1`.
    let (st, list_pending_1) = json_request(
        &app,
        Method::GET,
        "/api/v1/comms/rooms",
        &owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let listed_room_1 = list_pending_1["rooms"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["id"] == room_id.as_str())
        .expect("room must appear in list");
    assert_eq!(listed_room_1["pending_approval_count"], 1);
    let (st, detail_pending_1) = json_request(
        &app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{room_id}"),
        &owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(detail_pending_1["room"]["pending_approval_count"], 1);

    // Verify Decision Inbox surfaces the card with `comms_room_id` so InboxView shows Open Agent Room.
    let (st, inbox_list) =
        json_request(&app, Method::GET, "/api/v1/inbox", &owner_bearer, None).await;
    assert_eq!(st, StatusCode::OK);
    let inbox_card = inbox_list["cards"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"] == card1_id.as_str())
        .expect("approval card must appear in /api/v1/inbox");
    assert_eq!(inbox_card["comms_room_id"], room_id.as_str());

    let (st, resolved_1) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/approvals/{card1_id}/resolve"),
        &owner_bearer,
        Some(json!({ "approve": true, "note": "Looks safe" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "inline approve failed: {resolved_1}");
    assert_eq!(resolved_1["room_id"], room_id.as_str());
    assert_eq!(resolved_1["decision_card_id"], card1_id.as_str());
    assert_eq!(resolved_1["approved"], true);

    wait_for_turn_completed(&backend, &org_id, &room_id, &turn1_id).await;
    let (st, list_after_approve) = json_request(
        &app,
        Method::GET,
        "/api/v1/comms/rooms",
        &owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let listed_after_approve = list_after_approve["rooms"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["id"] == room_id.as_str())
        .unwrap();
    assert_eq!(listed_after_approve["pending_approval_count"], 0);
    let msgs_1 = backend
        .list_comms_messages(&org_id, &room_id)
        .await
        .unwrap();
    assert!(
        msgs_1
            .iter()
            .any(|m| m.content.contains("Approval granted")),
        "turn must resume and post message after inline approval"
    );
    let evs_1 = backend
        .list_comms_events(&org_id, &room_id, req_seq_1)
        .await
        .unwrap();
    assert!(evs_1.iter().any(|e| {
        e.event_type == "approval_resolved"
            && e.payload_json["decision_card_id"] == card1_id.as_str()
            && e.payload_json["approved"] == true
    }));

    // 1b. Inline REJECT via `POST /api/v1/comms/rooms/{room_id}/approvals/{card_id}/resolve`.
    let latest_seq_1 = evs_1.last().map(|e| e.seq).unwrap_or(req_seq_1);
    scripts
        .lock()
        .unwrap()
        .push_back(ApprovalTurnScript::RequestAction {
            action: ActionType::PushCode,
            summary: "Edit src/lib.rs".to_string(),
        });
    let (st, posted2) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/messages"),
        &owner_bearer,
        Some(json!({
            "content": "Try editing lib.rs.",
            "mentioned_agent_ids": [a2]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let turn2_id = RoomTurnId::new(posted2["enqueued_turns"][0]["id"].as_str().unwrap()).unwrap();
    let (req_seq_2, card2_id, _) =
        wait_for_approval_requested(&backend, &org_id, &room_id, latest_seq_1).await;

    let (st, detail_pending_2) = json_request(
        &app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{room_id}"),
        &owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(detail_pending_2["room"]["pending_approval_count"], 1);

    let (st, resolved_2) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/approvals/{card2_id}/resolve"),
        &owner_bearer,
        Some(json!({ "approve": false, "note": "Hold edits for now" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "inline reject failed: {resolved_2}");
    assert_eq!(resolved_2["approved"], false);

    wait_for_turn_completed(&backend, &org_id, &room_id, &turn2_id).await;
    let (st, detail_after_reject) = json_request(
        &app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{room_id}"),
        &owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(detail_after_reject["room"]["pending_approval_count"], 0);
    let msgs_2 = backend
        .list_comms_messages(&org_id, &room_id)
        .await
        .unwrap();
    assert!(
        msgs_2
            .iter()
            .any(|m| m.content.contains("Approval rejected") && m.content.contains("Hold edits")),
        "turn must observe rejection note and post message"
    );
    let evs_2 = backend
        .list_comms_events(&org_id, &room_id, req_seq_2)
        .await
        .unwrap();
    assert!(evs_2.iter().any(|e| {
        e.event_type == "approval_resolved"
            && e.payload_json["decision_card_id"] == card2_id.as_str()
            && e.payload_json["approved"] == false
    }));

    // 1c. Resolve via Decision Inbox (`POST /api/v1/inbox/{card_id}/resolve`) -> wakes turn
    //     WITHOUT posting an escalation resume owner message!
    let latest_seq_2 = evs_2.last().map(|e| e.seq).unwrap_or(req_seq_2);
    scripts
        .lock()
        .unwrap()
        .push_back(ApprovalTurnScript::RequestAction {
            action: ActionType::RunTests,
            summary: "Run integration tests".to_string(),
        });
    let (st, posted3) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/messages"),
        &owner_bearer,
        Some(json!({
            "content": "Run integration check.",
            "mentioned_agent_ids": [a2]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let turn3_id = RoomTurnId::new(posted3["enqueued_turns"][0]["id"].as_str().unwrap()).unwrap();
    let (req_seq_3, card3_id, backed_3) =
        wait_for_approval_requested(&backend, &org_id, &room_id, latest_seq_2).await;
    assert!(backed_3);

    let msg_count_before_inbox = backend
        .list_comms_messages(&org_id, &room_id)
        .await
        .unwrap()
        .len();
    let (st, inbox_res) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/inbox/{card3_id}/resolve"),
        &owner_bearer,
        Some(json!({ "action": "accept", "note": "Approved from Inbox" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "inbox resolve failed: {inbox_res}");
    assert_eq!(inbox_res["comms_room_delivered"], json!(true));

    wait_for_turn_completed(&backend, &org_id, &room_id, &turn3_id).await;
    let msgs_3 = backend
        .list_comms_messages(&org_id, &room_id)
        .await
        .unwrap();
    // Only the agent's resumed reply should be appended (+1), NEVER an Owner escalation resume message!
    assert_eq!(msgs_3.len(), msg_count_before_inbox + 1);
    assert!(msgs_3.last().unwrap().content.contains("Approval granted"));
    let evs_3 = backend
        .list_comms_events(&org_id, &room_id, req_seq_3)
        .await
        .unwrap();
    assert!(evs_3.iter().any(|e| {
        e.event_type == "approval_resolved"
            && e.payload_json["decision_card_id"] == card3_id.as_str()
            && e.payload_json["approved"] == true
    }));

    // 1d. Fail-closed privileged action (`ModifyInfrastructure`) emits `blocked_requires_owner_approval`.
    let latest_seq_3 = evs_3.last().map(|e| e.seq).unwrap_or(req_seq_3);
    scripts
        .lock()
        .unwrap()
        .push_back(ApprovalTurnScript::RequestAction {
            action: ActionType::ModifyInfrastructure,
            summary: "terraform apply".to_string(),
        });
    let (st, posted4) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/messages"),
        &owner_bearer,
        Some(json!({
            "content": "Apply infra.",
            "mentioned_agent_ids": [a2]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let turn4_id = RoomTurnId::new(posted4["enqueued_turns"][0]["id"].as_str().unwrap()).unwrap();
    wait_for_turn_completed(&backend, &org_id, &room_id, &turn4_id).await;
    let evs_4 = backend
        .list_comms_events(&org_id, &room_id, latest_seq_3)
        .await
        .unwrap();
    assert!(evs_4.iter().any(|e| {
        e.event_type == "approval_resolved"
            && e.payload_json["approved"] == false
            && e.payload_json["resolution"] == "blocked_requires_owner_approval"
    }));

    // --- Part 2: Room-scoped live approval (org with NO active product -> backed_by_inbox: false) ---
    let scripts_np = Arc::new(Mutex::new(VecDeque::new()));
    let (app_np, backend_np, org_np, np_a1, np_a2, owner_np, _) =
        build_env(false, Arc::clone(&scripts_np)).await;
    let (st, created_np) = json_request(
        &app_np,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_np,
        Some(json!({
            "title": "No-Product Workspace Room",
            "participant_agent_ids": [np_a1, np_a2],
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_np = RoomId::new(created_np["room"]["id"].as_str().unwrap()).unwrap();

    scripts_np
        .lock()
        .unwrap()
        .push_back(ApprovalTurnScript::RequestAction {
            action: ActionType::RunTests,
            summary: "Run local check".to_string(),
        });
    let (st, posted_np) = json_request(
        &app_np,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_np}/messages"),
        &owner_np,
        Some(json!({
            "content": "Run local check.",
            "mentioned_agent_ids": [np_a2]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let turn_np_id =
        RoomTurnId::new(posted_np["enqueued_turns"][0]["id"].as_str().unwrap()).unwrap();
    let (req_seq_np, card_np_id, backed_np) =
        wait_for_approval_requested(&backend_np, &org_np, &room_np, 0).await;
    assert!(
        !backed_np,
        "org without active products must issue room-scoped live approval (backed_by_inbox: false)"
    );

    let (st, resolved_np) = json_request(
        &app_np,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_np}/approvals/{card_np_id}/resolve"),
        &owner_np,
        Some(json!({ "approve": true })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "room-scoped inline approve failed: {resolved_np}"
    );
    assert_eq!(resolved_np["approved"], true);

    // Double-resolving the same room-scoped approval must return 409 Conflict.
    let (st_dup, _) = json_request(
        &app_np,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_np}/approvals/{card_np_id}/resolve"),
        &owner_np,
        Some(json!({ "approve": true })),
    )
    .await;
    assert_eq!(st_dup, StatusCode::CONFLICT);

    wait_for_turn_completed(&backend_np, &org_np, &room_np, &turn_np_id).await;
    let evs_np = backend_np
        .list_comms_events(&org_np, &room_np, req_seq_np)
        .await
        .unwrap();
    assert!(evs_np.iter().any(|e| {
        e.event_type == "approval_resolved"
            && e.payload_json["decision_card_id"] == card_np_id.as_str()
            && e.payload_json["approved"] == true
    }));
}

#[tokio::test]
async fn comms_room_pause_and_close_cancel_pending_approvals_and_interrupt_turn() {
    use dispatch_core::{ActionType, CommsTurnStatus, DecisionCardId};
    use dispatch_server::owner::backend::OwnerBackend;
    use dispatch_server::runtime::ChatApprovalRequest;

    struct BlockingApprovalHarness;

    #[async_trait]
    impl HarnessProvider for BlockingApprovalHarness {
        fn runtime_kind(&self) -> RuntimeKind {
            RuntimeKind::Codex
        }

        fn descriptor(&self) -> HarnessProviderDescriptor {
            HarnessProviderDescriptor {
                runtime_kind: RuntimeKind::Codex,
                provider_id: "codex-blocking-approval".to_string(),
                display_name: "Codex Blocking Approval".to_string(),
                configured: true,
                models: vec!["gpt-5.3-codex".to_string()],
                capabilities: HarnessCapabilities {
                    supports_streaming: true,
                    supports_session_resume: false,
                    supports_mcp: true,
                    supports_steer: false,
                    supports_interrupt: true,
                    supports_worktree_edits: false,
                    supports_native_compact: false,
                },
            }
        }

        async fn run_turn(
            &self,
            req: ChatProviderTurnRequest,
            _events: mpsc::Sender<ChatTurnEvent>,
        ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
            let bridge = req.approval_bridge.expect("approval bridge wired");
            let mut pending = bridge
                .request_approval(ChatApprovalRequest {
                    action: ActionType::RunTests,
                    summary: "Long-running approval check".to_string(),
                    repository: None,
                })
                .await
                .expect("pending approval created");
            let _ = pending.receiver_mut().await;
            Ok(ChatProviderTurnOutput {
                new_handle: None,
                model: Some("gpt-5.3-codex".to_string()),
                final_text: Some("Finished".to_string()),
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

    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env.insert("DISPATCH_WEB_ORIGIN".into(), WEB_ORIGIN.into());
    let config = Arc::new(ServerConfig::from_map(&env).expect("valid config"));

    let session_store = Arc::new(InMemorySessionStore::new());
    let worker_store = Arc::new(InMemoryWorkerTokenStore::new());
    let now = Utc::now();
    let owner_bearer = format!("{NATIVE_OWNER_TOKEN_PREFIX}cancel_owner_secret");
    session_store
        .create(OwnerSession::new(
            "sess_cancel_owner".into(),
            hash_native_owner_token(&owner_bearer),
            SessionKind::NativeBearer,
            "owner-cancel".into(),
            Some("owner@example.com".into()),
            Some("Owner".into()),
            None,
            now,
            now + ChronoDuration::hours(1),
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
    let org_id = OrgId::new("org_appr_cancel").unwrap();
    backend
        .seed_organization(Organization::new(org_id.clone(), "Cancel Org", "cancel-org").unwrap())
        .await
        .unwrap();
    let prod_id = ProductId::new("prod_cancel_1").unwrap();
    backend
        .seed_product_policy(ProductPolicy::new(
            org_id.clone(),
            prod_id.clone(),
            PolicyScope::new(
                [RepoIdentifier::parse("acme/cancel").unwrap()],
                [TargetEnvironment::development()],
                [ActionType::ReadRepo, ActionType::RunTests],
            )
            .unwrap(),
        ))
        .await;
    let team_id = TeamId::new("team_cancel").unwrap();
    backend
        .seed_team(Team::new(team_id.clone(), org_id.clone(), "Team", "TM").unwrap())
        .await
        .unwrap();
    let a1 = AgentId::new("agent_cancel_1").unwrap();
    backend
        .seed_agent(
            Agent::new(
                a1.clone(),
                org_id.clone(),
                team_id,
                "Worker",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();

    let state = AppState::with_auth(config, auth)
        .with_owner_backend(backend.clone())
        .with_chat_provider(Arc::new(BlockingApprovalHarness));
    let app = build_router(state).expect("build router");

    for (label, action_endpoint, body) in [
        ("pause", "pause", Some(json!({ "reason": "Owner paused" }))),
        ("close", "close", None),
    ] {
        let (st, created) = json_request(
            &app,
            Method::POST,
            "/api/v1/comms/rooms",
            &owner_bearer,
            Some(json!({
                "title": format!("Cancel via {label}"),
                "participant_agent_ids": [a1],
                "product_id": prod_id.as_str(),
                "initial_message": "Start approval-waiting turn",
                "mentioned_agent_ids": [a1],
            })),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
        let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();
        let turn_id = RoomTurnId::new(created["turns"][0]["id"].as_str().unwrap()).unwrap();

        // Wait until `approval_requested` is persisted AND verify `leased_until` was renewed.
        let mut card_id: Option<DecisionCardId> = None;
        for _ in 0..100 {
            let events = backend
                .list_comms_events(&org_id, &room_id, 0)
                .await
                .unwrap();
            if let Some(ev) = events.iter().find(|e| e.event_type == "approval_requested") {
                card_id = Some(
                    DecisionCardId::new(ev.payload_json["decision_card_id"].as_str().unwrap())
                        .unwrap(),
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let card_id = card_id.expect("approval_requested event must appear");

        let running_turns = backend.list_comms_turns(&org_id, &room_id).await.unwrap();
        let active_turn = running_turns.iter().find(|t| t.id == turn_id).unwrap();
        assert!(
            active_turn.leased_until.is_some(),
            "waiting on approval must renew turn leased_until so another replica cannot steal it"
        );

        // Trigger pause or close while turn is waiting on approval.
        let (st, act_res) = json_request(
            &app,
            Method::POST,
            &format!("/api/v1/comms/rooms/{room_id}/{action_endpoint}"),
            &owner_bearer,
            body,
        )
        .await;
        assert_eq!(st, StatusCode::OK, "{label} failed: {act_res}");
        assert_eq!(act_res["interrupted_active_turn"], true);

        // Verify the Decision Inbox card was atomically cancelled in storage.
        let card_rec = backend
            .get_decision_card_record(&org_id, &card_id)
            .await
            .unwrap()
            .expect("decision card exists");
        assert!(
            card_rec.card.resolution().is_some(),
            "pending approval card must be cancelled in storage on room {label}"
        );

        // Verify `approval_resolved` (cancelled) and `turn_interrupted` are persisted.
        let mut saw_cancelled = false;
        let mut saw_interrupted = false;
        for _ in 0..100 {
            let events = backend
                .list_comms_events(&org_id, &room_id, 0)
                .await
                .unwrap();
            saw_cancelled = events.iter().any(|e| {
                e.event_type == "approval_resolved"
                    && e.payload_json["decision_card_id"] == card_id.as_str()
                    && e.payload_json["approved"] == false
                    && e.payload_json["resolution"] == "cancelled"
            });
            let turns = backend.list_comms_turns(&org_id, &room_id).await.unwrap();
            saw_interrupted = turns
                .iter()
                .any(|t| t.id == turn_id && t.status == CommsTurnStatus::Interrupted);
            if saw_cancelled && saw_interrupted {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert!(
            saw_cancelled,
            "room {label} must emit approval_resolved with resolution=cancelled"
        );
        assert!(
            saw_interrupted,
            "room {label} must mark active approval-waiting turn as Interrupted"
        );
    }
}

#[tokio::test]
async fn comms_room_decision_card_delivery_atomically_persists_events_with_idempotent_retry() {
    use dispatch_core::{CommsMessageSenderKind, CommsRoomStatus, DecisionCardId, RoomMessageId};
    use dispatch_server::owner::backend::{AppendCommsMessageInput, CommsRoomEventSeed};

    let h = setup_comms_harness().await;

    let (st, created) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        Some(json!({
            "title": "Atomic Delivery Events Room",
            "participant_agent_ids": [h.lead_a_id, h.ic_a1_id],
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();

    let (st, esc) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/escalate"),
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "reason": "Need owner sign-off",
            "question": "Ship now?"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let card_id = DecisionCardId::new(esc["escalation_card_id"].as_str().unwrap()).unwrap();

    let msg_id = RoomMessageId::new("rmsg_atomic_delivery_1").unwrap();
    let input = AppendCommsMessageInput {
        id: msg_id.clone(),
        org_id: h.org_id.clone(),
        room_id: room_id.clone(),
        sender_kind: CommsMessageSenderKind::Owner,
        sender_agent_id: None,
        turn_id: None,
        content: "Owner approved escalation.".to_string(),
        mentioned_agent_ids: Vec::new(),
        model: None,
        tool_summary_json: None,
        resume_from_owner_input: true,
        expected_escalation_card_id: Some(card_id.clone()),
        require_no_escalation_card: false,
        allow_non_active_for_close: false,
        delivery_events: vec![
            CommsRoomEventSeed::RoomResumed {
                resumed_by: "decision_card_resolved".to_string(),
                decision_card_id: card_id.clone(),
            },
            CommsRoomEventSeed::MessagePosted {
                sender_name: Some("Owner".to_string()),
            },
        ],
    };

    let first = h
        .state
        .owner
        .backend()
        .append_comms_message_and_enqueue_turns(&input, &[])
        .await
        .expect("first atomic append succeeds");
    assert!(!first.already_existed);
    assert!(first.resumed_from_owner_input);
    assert_eq!(first.room.status, CommsRoomStatus::Active);
    assert_eq!(first.persisted_events.len(), 2);
    assert_eq!(first.persisted_events[0].event_type, "room_resumed");
    assert_eq!(first.persisted_events[1].event_type, "message_posted");
    assert_eq!(
        first.persisted_events[1].payload_json["message"]["id"],
        msg_id.as_str()
    );

    // Idempotent retry returns `already_existed: true` and persists zero duplicate events.
    let retry = h
        .state
        .owner
        .backend()
        .append_comms_message_and_enqueue_turns(&input, &[])
        .await
        .expect("idempotent retry succeeds");
    assert!(retry.already_existed);
    assert!(retry.persisted_events.is_empty());

    let all_events = h
        .state
        .owner
        .backend()
        .list_comms_events(&h.org_id, &room_id, 0)
        .await
        .unwrap();
    assert_eq!(
        all_events
            .iter()
            .filter(|e| e.event_type == "room_resumed")
            .count(),
        1
    );
    assert_eq!(
        all_events
            .iter()
            .filter(|e| {
                e.event_type == "message_posted"
                    && e.payload_json["message"]["id"] == msg_id.as_str()
            })
            .count(),
        1
    );
}

async fn setup_test_owner_auth(suffix: &str) -> (Arc<ServerConfig>, AuthService, String) {
    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "memory".into());
    env.insert("DISPATCH_WEB_ORIGIN".into(), WEB_ORIGIN.into());
    let config = Arc::new(ServerConfig::from_map(&env).expect("valid config"));
    let session_store = Arc::new(InMemorySessionStore::new());
    let worker_store = Arc::new(InMemoryWorkerTokenStore::new());
    let now = Utc::now();
    let owner_bearer = format!("{NATIVE_OWNER_TOKEN_PREFIX}owner_{suffix}_secret");
    session_store
        .create(OwnerSession::new(
            format!("sess_{suffix}"),
            hash_native_owner_token(&owner_bearer),
            SessionKind::NativeBearer,
            format!("owner-{suffix}"),
            Some("owner@example.com".into()),
            Some("Owner".into()),
            None,
            now,
            now + ChronoDuration::hours(1),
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
    (config, auth, owner_bearer)
}

#[tokio::test]
async fn cross_replica_approval_resolution_reconciles_and_wakes_owning_replica() {
    use dispatch_core::{ActionType, CommsTurnStatus, DecisionCardId, Product, ProductStatus};
    use dispatch_server::owner::OwnerBackend;
    use dispatch_server::owner::comms_engine::CommsRuntimeEngine;
    use dispatch_server::runtime::{ChatApprovalDecision, ChatApprovalRequest};

    struct CrossReplicaApprovalHarness;

    #[async_trait]
    impl HarnessProvider for CrossReplicaApprovalHarness {
        fn runtime_kind(&self) -> RuntimeKind {
            RuntimeKind::Codex
        }

        fn descriptor(&self) -> HarnessProviderDescriptor {
            HarnessProviderDescriptor {
                runtime_kind: RuntimeKind::Codex,
                provider_id: "codex-cross-replica".to_string(),
                display_name: "Codex Cross Replica".to_string(),
                configured: true,
                models: vec!["codex-test".to_string()],
                capabilities: HarnessCapabilities {
                    supports_streaming: true,
                    supports_session_resume: false,
                    supports_mcp: true,
                    supports_steer: false,
                    supports_interrupt: true,
                    supports_worktree_edits: false,
                    supports_native_compact: false,
                },
            }
        }

        async fn run_turn(
            &self,
            req: ChatProviderTurnRequest,
            _event_tx: mpsc::Sender<ChatTurnEvent>,
        ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
            let bridge = req.approval_bridge.expect("comms bridge present");
            let mut pending = bridge
                .request_approval(ChatApprovalRequest {
                    action: ActionType::RunTests,
                    summary: "Apply approved patch across replicas".to_string(),
                    repository: None,
                })
                .await
                .expect("pending approval created");
            let decision = tokio::time::timeout(Duration::from_secs(5), pending.receiver_mut())
                .await
                .expect("replica A must wake via reconciliation")
                .expect("oneshot must deliver decision");
            let text = match decision {
                ChatApprovalDecision::Approved { .. } => {
                    "Replica A resumed after Replica B approval"
                }
                ChatApprovalDecision::Rejected { .. } => "Replica A saw rejection",
            };
            Ok(ChatProviderTurnOutput {
                new_handle: None,
                final_text: Some(text.to_string()),
                model: Some("codex-test".to_string()),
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

    let (config, auth, owner_bearer) = setup_test_owner_auth("xrep_appr").await;
    let backend = Arc::new(InMemoryOwnerBackend::new());
    let org_id = OrgId::new("org_xrep_appr").unwrap();
    backend
        .seed_organization(
            Organization::new(org_id.clone(), "Cross Replica Org", "xrep-org").unwrap(),
        )
        .await
        .unwrap();
    let prod_id = ProductId::new("prod_xrep_appr").unwrap();
    backend
        .seed_product(
            Product::new(
                prod_id.clone(),
                org_id.clone(),
                "XRep Product",
                "xrep",
                "",
                ProductStatus::Active,
            )
            .unwrap(),
        )
        .await;
    let team_id = TeamId::new("team_xrep_appr").unwrap();
    backend
        .seed_team(Team::new(team_id.clone(), org_id.clone(), "Team", "TM").unwrap())
        .await
        .unwrap();
    let agent_id = AgentId::new("agent_xrep_1").unwrap();
    backend
        .seed_agent(
            Agent::new(
                agent_id.clone(),
                org_id.clone(),
                team_id,
                "Worker",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();

    // Replica A runs the turn and holds the local pending approval waiter.
    let replica_a = CommsRuntimeEngine::new()
        .with_approval_timeout(Duration::from_secs(2))
        .with_turn_timeout(Duration::from_secs(10));
    let mut state_a = AppState::with_auth(config.clone(), auth.clone())
        .with_owner_backend(backend.clone())
        .with_chat_provider(Arc::new(CrossReplicaApprovalHarness));
    state_a.comms_runtime = replica_a;
    let app_a = build_router(state_a).expect("build router A");

    // Replica B is an independent `CommsRuntimeEngine` sharing the same backend (no local waiter).
    let replica_b = CommsRuntimeEngine::new();
    let mut state_b = AppState::with_auth(config, auth).with_owner_backend(backend.clone());
    state_b.comms_runtime = replica_b;
    let app_b = build_router(state_b).expect("build router B");

    let (st, created) = json_request(
        &app_a,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "Cross-Replica Approval Room",
            "participant_agent_ids": [agent_id],
            "product_id": prod_id.as_str(),
            "initial_message": "Run guarded patch",
            "mentioned_agent_ids": [agent_id],
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();
    let turn_id = RoomTurnId::new(created["turns"][0]["id"].as_str().unwrap()).unwrap();

    // Wait for Replica A to persist `approval_requested` and its Decision Inbox card.
    let mut card_id = None;
    for _ in 0..100 {
        let events = backend
            .list_comms_events(&org_id, &room_id, 0)
            .await
            .unwrap();
        if let Some(ev) = events.iter().find(|e| e.event_type == "approval_requested") {
            card_id = Some(
                DecisionCardId::new(ev.payload_json["decision_card_id"].as_str().unwrap()).unwrap(),
            );
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let card_id = card_id.expect("approval_requested must be emitted");

    // Replica B resolves the approval via HTTP (not holding Replica A's waiter!).
    let (st, resolve_res) = json_request(
        &app_b,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/approvals/{card_id}/resolve"),
        &owner_bearer,
        Some(json!({
            "approve": true,
            "note": "Approved from Replica B"
        })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "Replica B cross-replica resolve failed: {resolve_res}"
    );
    assert_eq!(resolve_res["approved"], true);

    // Replica A's heartbeat reconciler must detect the terminal card, confirm the turn lease,
    // emit the single authoritative `approval_resolved` event, wake the turn, and post the reply.
    let completed = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let turns = backend.list_comms_turns(&org_id, &room_id).await.unwrap();
            if turns
                .iter()
                .any(|t| t.id == turn_id && t.status == CommsTurnStatus::Completed)
            {
                break true;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("Replica A turn must wake and complete via cross-replica reconciliation");
    assert!(completed);

    let events_after_complete = backend
        .list_comms_events(&org_id, &room_id, 0)
        .await
        .unwrap();
    let matching_resolved: Vec<_> = events_after_complete
        .iter()
        .filter(|e| {
            e.event_type == "approval_resolved"
                && e.payload_json["decision_card_id"] == card_id.as_str()
        })
        .collect();
    assert_eq!(
        matching_resolved.len(),
        1,
        "owning replica must emit a single authoritative approval_resolved event: {matching_resolved:?}"
    );
    assert_eq!(matching_resolved[0].payload_json["approved"], true);

    let messages = backend
        .list_comms_messages(&org_id, &room_id)
        .await
        .unwrap();
    assert!(
        messages.iter().any(|m| m
            .content
            .contains("Replica A resumed after Replica B approval")),
        "Replica A must complete turn with post-approval message"
    );

    // Non-inbox room-scoped card ID unknown to Replica B must return 404 NotFound (never false delivery).
    let missing_card = DecisionCardId::new("card_local_only_non_inbox").unwrap();
    let (st, _err_body) = json_request(
        &app_b,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/approvals/{missing_card}/resolve"),
        &owner_bearer,
        Some(json!({ "approve": true })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::NOT_FOUND,
        "non-inbox approval absent from Replica B must return 404 NotFound"
    );
}

#[tokio::test]
async fn concurrent_pause_during_approval_request_leaves_zero_orphaned_pending_cards() {
    use dispatch_core::{ActionType, Product, ProductStatus};
    use dispatch_server::owner::OwnerBackend;
    use dispatch_server::runtime::ChatApprovalRequest;

    struct RacingApprovalHarness {
        entered_request: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl HarnessProvider for RacingApprovalHarness {
        fn runtime_kind(&self) -> RuntimeKind {
            RuntimeKind::Codex
        }

        fn descriptor(&self) -> HarnessProviderDescriptor {
            HarnessProviderDescriptor {
                runtime_kind: RuntimeKind::Codex,
                provider_id: "codex-race-pause".to_string(),
                display_name: "Codex Race Pause".to_string(),
                configured: true,
                models: vec!["codex-test".to_string()],
                capabilities: HarnessCapabilities {
                    supports_streaming: true,
                    supports_session_resume: false,
                    supports_mcp: true,
                    supports_steer: false,
                    supports_interrupt: true,
                    supports_worktree_edits: false,
                    supports_native_compact: false,
                },
            }
        }

        async fn run_turn(
            &self,
            req: ChatProviderTurnRequest,
            _event_tx: mpsc::Sender<ChatTurnEvent>,
        ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
            let bridge = req.approval_bridge.expect("comms bridge present");
            self.entered_request.notify_waiters();
            let pending = bridge
                .request_approval(ChatApprovalRequest {
                    action: ActionType::RunTests,
                    summary: "Mutate file under concurrent pause".to_string(),
                    repository: None,
                })
                .await;
            if let Some(mut p) = pending {
                let _ = p.receiver_mut().await;
            }
            Err(ChatProviderError::Interrupted {
                reason: "interrupted".to_string(),
                partial_text: None,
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

    let (config, auth, owner_bearer) = setup_test_owner_auth("race_pause").await;
    let backend = Arc::new(InMemoryOwnerBackend::new());
    let org_id = OrgId::new("org_race_pause").unwrap();
    backend
        .seed_organization(
            Organization::new(org_id.clone(), "Race Pause Org", "race-pause-org").unwrap(),
        )
        .await
        .unwrap();
    let prod_id = ProductId::new("prod_race_pause").unwrap();
    backend
        .seed_product(
            Product::new(
                prod_id.clone(),
                org_id.clone(),
                "Race Product",
                "race",
                "",
                ProductStatus::Active,
            )
            .unwrap(),
        )
        .await;
    let team_id = TeamId::new("team_race_pause").unwrap();
    backend
        .seed_team(Team::new(team_id.clone(), org_id.clone(), "Team", "TM").unwrap())
        .await
        .unwrap();
    let agent_id = AgentId::new("agent_race_1").unwrap();
    backend
        .seed_agent(
            Agent::new(
                agent_id.clone(),
                org_id.clone(),
                team_id,
                "Worker",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();

    let entered = Arc::new(tokio::sync::Notify::new());
    let state = AppState::with_auth(config, auth)
        .with_owner_backend(backend.clone())
        .with_chat_provider(Arc::new(RacingApprovalHarness {
            entered_request: Arc::clone(&entered),
        }));
    let app = build_router(state).expect("build router");

    // Exercise 6 rapid concurrent pause races at varying microsecond offsets.
    for iter in 0..6u64 {
        let notified = entered.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        let (st, created) = json_request(
            &app,
            Method::POST,
            "/api/v1/comms/rooms",
            &owner_bearer,
            Some(json!({
                "title": format!("Race Room {iter}"),
                "participant_agent_ids": [agent_id],
                "product_id": prod_id.as_str(),
                "initial_message": "Start racing approval",
                "mentioned_agent_ids": [agent_id],
            })),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
        let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();

        tokio::time::timeout(Duration::from_secs(3), notified)
            .await
            .expect("harness must enter request_approval");
        if iter > 0 {
            tokio::time::sleep(Duration::from_millis(iter * 2)).await;
        }

        let (st, pause_res) = json_request(
            &app,
            Method::POST,
            &format!("/api/v1/comms/rooms/{room_id}/pause"),
            &owner_bearer,
            Some(json!({ "reason": "Concurrent pause" })),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "pause failed: {pause_res}");

        // Wait briefly for any drop-guard cleanup task to settle.
        tokio::time::timeout(Duration::from_secs(3), async {
            loop {
                let turns = backend.list_comms_turns(&org_id, &room_id).await.unwrap();
                if turns.iter().all(|t| t.status.is_terminal()) {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
        })
        .await
        .expect("turn must settle");
        tokio::time::sleep(Duration::from_millis(30)).await;

        // Every created Decision Inbox card for this room MUST be resolved (ZERO orphaned Pending).
        let all_cards = backend.list_decision_cards_for_org(&org_id).await.unwrap();
        let room_cards: Vec<_> = all_cards
            .into_iter()
            .filter(|c| {
                c.inbox_metadata
                    .get("comms_room_id")
                    .and_then(Value::as_str)
                    == Some(room_id.as_str())
            })
            .collect();
        for card_rec in &room_cards {
            assert!(
                !card_rec.card.is_pending(),
                "iteration {iter}: card {} must NOT be left Pending after concurrent pause!",
                card_rec.card.id()
            );
            let events = backend
                .list_comms_events(&org_id, &room_id, 0)
                .await
                .unwrap();
            assert!(
                events.iter().any(|e| {
                    e.event_type == "approval_resolved"
                        && e.payload_json["decision_card_id"] == card_rec.card.id().as_str()
                        && e.payload_json["resolution"] == "cancelled"
                }),
                "iteration {iter}: cancelled card {} must persist approval_resolved(cancelled)",
                card_rec.card.id()
            );
        }
    }
}

#[tokio::test]
async fn atomic_stale_turn_recovery_respects_renewed_lease_and_lost_lease_interrupts_approval_wait()
{
    use dispatch_core::{ActionType, CommsTurnStatus, Product, ProductStatus};
    use dispatch_server::owner::OwnerBackend;
    use dispatch_server::owner::backend::CompleteCommsTurnInput;
    use dispatch_server::owner::comms_engine::CommsRuntimeEngine;
    use dispatch_server::runtime::ChatApprovalRequest;

    struct LeaseLostApprovalHarness {
        approval_started: Arc<tokio::sync::Notify>,
    }

    #[async_trait]
    impl HarnessProvider for LeaseLostApprovalHarness {
        fn runtime_kind(&self) -> RuntimeKind {
            RuntimeKind::Codex
        }

        fn descriptor(&self) -> HarnessProviderDescriptor {
            HarnessProviderDescriptor {
                runtime_kind: RuntimeKind::Codex,
                provider_id: "codex-lease-lost".to_string(),
                display_name: "Codex Lease Lost".to_string(),
                configured: true,
                models: vec!["codex-test".to_string()],
                capabilities: HarnessCapabilities {
                    supports_streaming: true,
                    supports_session_resume: false,
                    supports_mcp: true,
                    supports_steer: false,
                    supports_interrupt: true,
                    supports_worktree_edits: false,
                    supports_native_compact: false,
                },
            }
        }

        async fn run_turn(
            &self,
            req: ChatProviderTurnRequest,
            _event_tx: mpsc::Sender<ChatTurnEvent>,
        ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
            let bridge = req.approval_bridge.expect("comms bridge present");
            let mut pending = bridge
                .request_approval(ChatApprovalRequest {
                    action: ActionType::RunTests,
                    summary: "Long approval wait".to_string(),
                    repository: None,
                })
                .await
                .expect("pending approval");
            self.approval_started.notify_waiters();
            let _ = pending.receiver_mut().await;
            tokio::time::sleep(Duration::from_secs(10)).await;
            Ok(ChatProviderTurnOutput {
                new_handle: None,
                final_text: Some("should not complete".to_string()),
                model: None,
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

    let (config, auth, owner_bearer) = setup_test_owner_auth("atomic_lease").await;
    let backend = Arc::new(InMemoryOwnerBackend::new());
    let org_id = OrgId::new("org_atomic_lease").unwrap();
    backend
        .seed_organization(Organization::new(org_id.clone(), "Lease Org", "lease-org").unwrap())
        .await
        .unwrap();
    let prod_id = ProductId::new("prod_atomic_lease").unwrap();
    backend
        .seed_product(
            Product::new(
                prod_id.clone(),
                org_id.clone(),
                "Lease Product",
                "lease",
                "",
                ProductStatus::Active,
            )
            .unwrap(),
        )
        .await;
    let team_id = TeamId::new("team_atomic_lease").unwrap();
    backend
        .seed_team(Team::new(team_id.clone(), org_id.clone(), "Team", "TM").unwrap())
        .await
        .unwrap();
    let agent_id = AgentId::new("agent_lease_1").unwrap();
    backend
        .seed_agent(
            Agent::new(
                agent_id.clone(),
                org_id.clone(),
                team_id,
                "Worker",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();

    let started = Arc::new(tokio::sync::Notify::new());
    let engine = CommsRuntimeEngine::new()
        .with_approval_timeout(Duration::from_millis(200))
        .with_orphan_running_grace(Duration::from_millis(50));
    let mut state = AppState::with_auth(config, auth)
        .with_owner_backend(backend.clone())
        .with_chat_provider(Arc::new(LeaseLostApprovalHarness {
            approval_started: Arc::clone(&started),
        }));
    state.comms_runtime = engine;
    let app = build_router(state).expect("build router");

    let notified = started.notified();
    tokio::pin!(notified);
    notified.as_mut().enable();

    let (st, created) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "Atomic Lease Room",
            "participant_agent_ids": [agent_id],
            "product_id": prod_id.as_str(),
            "initial_message": "Hold approval wait",
            "mentioned_agent_ids": [agent_id],
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();
    let turn_id = RoomTurnId::new(created["turns"][0]["id"].as_str().unwrap()).unwrap();

    tokio::time::timeout(Duration::from_secs(3), notified)
        .await
        .expect("harness must enter approval wait");

    // 1. Renewed lease MUST NOT be overwritten by `fail_stale_running_comms_turn_if_expired`!
    let renewed_until = chrono::Utc::now() + ChronoDuration::seconds(60);
    assert!(
        backend
            .renew_comms_turn_lease(&org_id, &room_id, &turn_id, renewed_until)
            .await
            .unwrap()
    );
    let failed_early = backend
        .fail_stale_running_comms_turn_if_expired(
            &org_id,
            &room_id,
            &turn_id,
            chrono::Utc::now(),
            ChronoDuration::seconds(0),
            "Should not overwrite renewed lease",
        )
        .await
        .unwrap();
    assert!(
        !failed_early,
        "renewed lease must prevent atomic stale-turn recovery from failing the turn"
    );
    let turns_still_running = backend.list_comms_turns(&org_id, &room_id).await.unwrap();
    assert_eq!(
        turns_still_running
            .iter()
            .find(|t| t.id == turn_id)
            .unwrap()
            .status,
        CommsTurnStatus::Running
    );

    // 2. Once the turn is marked terminal externally (simulating lease loss), the approval
    // heartbeat's `renew_comms_turn_lease` gets `Ok(false)` and interrupts the local turn + cancels
    // the pending Inbox card!
    let _ = backend
        .complete_comms_turn(&CompleteCommsTurnInput {
            org_id: org_id.clone(),
            room_id: room_id.clone(),
            turn_id: turn_id.clone(),
            status: CommsTurnStatus::Failed,
            error_message: Some("Simulated remote lease takeover".to_string()),
        })
        .await
        .unwrap();

    // Verify `renew_comms_turn_lease` now returns Ok(false) and the heartbeat interrupts the turn
    // and cancels its Decision Inbox card.
    assert!(
        !backend
            .renew_comms_turn_lease(&org_id, &room_id, &turn_id, renewed_until)
            .await
            .unwrap()
    );
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            let cards = backend.list_decision_cards_for_org(&org_id).await.unwrap();
            let room_cards: Vec<_> = cards
                .into_iter()
                .filter(|c| {
                    c.inbox_metadata
                        .get("comms_room_id")
                        .and_then(Value::as_str)
                        == Some(room_id.as_str())
                })
                .collect();
            if !room_cards.is_empty() && room_cards.iter().all(|c| !c.card.is_pending()) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect(
        "lease loss detected by heartbeat must interrupt turn and cancel pending approval card",
    );
}

#[tokio::test]
async fn room_tool_approval_resolution_and_cancellation_leave_linked_blocked_ticket_untouched() {
    use dispatch_core::{
        ActionType, BlockerState, DecisionCard, DecisionCardId, DecisionCardKind, Product,
        ProductStatus, ProjectId, ProjectUsage, TicketId, TicketStage, TicketWorkflow,
    };
    use dispatch_server::db::{ProjectRecord, ProjectStatus, TicketRecord};
    use dispatch_server::owner::OwnerBackend;
    use dispatch_server::runtime::{ChatApprovalDecision, ChatApprovalRequest};

    struct TwoPhaseApprovalHarness;

    #[async_trait]
    impl HarnessProvider for TwoPhaseApprovalHarness {
        fn runtime_kind(&self) -> RuntimeKind {
            RuntimeKind::Codex
        }

        fn descriptor(&self) -> HarnessProviderDescriptor {
            HarnessProviderDescriptor {
                runtime_kind: RuntimeKind::Codex,
                provider_id: "codex-ticket-decouple".to_string(),
                display_name: "Codex Ticket Decouple".to_string(),
                configured: true,
                models: vec!["codex-test".to_string()],
                capabilities: HarnessCapabilities {
                    supports_streaming: true,
                    supports_session_resume: false,
                    supports_mcp: true,
                    supports_steer: false,
                    supports_interrupt: true,
                    supports_worktree_edits: false,
                    supports_native_compact: false,
                },
            }
        }

        async fn run_turn(
            &self,
            req: ChatProviderTurnRequest,
            _event_tx: mpsc::Sender<ChatTurnEvent>,
        ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
            let bridge = req.approval_bridge.expect("comms bridge present");
            let mut pending = bridge
                .request_approval(ChatApprovalRequest {
                    action: ActionType::RunTests,
                    summary: "Room tool write check".to_string(),
                    repository: None,
                })
                .await
                .expect("pending approval created");
            let dec = tokio::time::timeout(Duration::from_secs(5), pending.receiver_mut())
                .await
                .expect("decision")
                .expect("oneshot");
            let msg = match dec {
                ChatApprovalDecision::Approved { .. } => "Tool approved",
                ChatApprovalDecision::Rejected { .. } => "Tool rejected",
            };
            Ok(ChatProviderTurnOutput {
                new_handle: None,
                final_text: Some(msg.to_string()),
                model: None,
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

    let (config, auth, owner_bearer) = setup_test_owner_auth("tkt_decouple").await;
    let backend = Arc::new(InMemoryOwnerBackend::new());
    let now = Utc::now();
    let org_id = OrgId::new("org_tkt_decouple").unwrap();
    backend
        .seed_organization(
            Organization::new(org_id.clone(), "Ticket Decouple Org", "tkt-decouple-org").unwrap(),
        )
        .await
        .unwrap();
    let prod_id = ProductId::new("prod_tkt_decouple").unwrap();
    backend
        .seed_product(
            Product::new(
                prod_id.clone(),
                org_id.clone(),
                "Decouple Product",
                "decouple",
                "",
                ProductStatus::Active,
            )
            .unwrap(),
        )
        .await;
    let proj_id = ProjectId::new("proj_tkt_decouple").unwrap();
    backend
        .seed_project(ProjectRecord {
            id: proj_id.clone(),
            org_id: org_id.clone(),
            product_id: prod_id.clone(),
            title: "Decouple Project".to_string(),
            description: String::new(),
            status: ProjectStatus::Active,
            usage: ProjectUsage::default(),
            created_at: now,
            updated_at: now,
        })
        .await;
    let team_id = TeamId::new("team_tkt_decouple").unwrap();
    backend
        .seed_team(Team::new(team_id.clone(), org_id.clone(), "Team", "TM").unwrap())
        .await
        .unwrap();
    let agent_id = AgentId::new("agent_tkt_decouple_1").unwrap();
    backend
        .seed_agent(
            Agent::new(
                agent_id.clone(),
                org_id.clone(),
                team_id,
                "Worker",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();

    let blocked_ticket_id = TicketId::new("tkt_blocked_decouple").unwrap();
    let initial_blocker = BlockerState {
        reason: "Waiting on external security review".to_string(),
        owner: "security-lead".to_string(),
        next_action: "Complete review checklist".to_string(),
        prior_stage: TicketStage::InProgress,
    };
    backend
        .seed_ticket(TicketRecord {
            id: blocked_ticket_id.clone(),
            org_id: org_id.clone(),
            product_id: prod_id.clone(),
            project_id: proj_id.clone(),
            parent_ticket_id: None,
            assigned_agent_id: Some(agent_id.clone()),
            linear_issue_id: None,
            title: "Blocked Linked Ticket".to_string(),
            description: String::new(),
            workflow: TicketWorkflow::new_blocked(initial_blocker.clone()).unwrap(),
            created_at: now,
            updated_at: now,
        })
        .await;

    let state = AppState::with_auth(config, auth)
        .with_owner_backend(backend.clone())
        .with_chat_provider(Arc::new(TwoPhaseApprovalHarness));
    let app = build_router(state).expect("build router");

    // Test both approving and rejecting a room tool approval in a room linked to the blocked ticket.
    for (case_label, approve) in [("approve", true), ("reject", false)] {
        let (st, created) = json_request(
            &app,
            Method::POST,
            "/api/v1/comms/rooms",
            &owner_bearer,
            Some(json!({
                "title": format!("Ticket Linked Room ({case_label})"),
                "participant_agent_ids": [agent_id],
                "product_id": prod_id.as_str(),
                "project_id": proj_id.as_str(),
                "ticket_id": blocked_ticket_id.as_str(),
                "initial_message": "Attempt guarded tool action",
                "mentioned_agent_ids": [agent_id],
            })),
        )
        .await;
        assert_eq!(st, StatusCode::CREATED);
        let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();

        let mut card_id = None;
        for _ in 0..100 {
            let events = backend
                .list_comms_events(&org_id, &room_id, 0)
                .await
                .unwrap();
            if let Some(ev) = events.iter().find(|e| e.event_type == "approval_requested") {
                card_id = Some(
                    DecisionCardId::new(ev.payload_json["decision_card_id"].as_str().unwrap())
                        .unwrap(),
                );
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let card_id = card_id.expect("approval_requested emitted");

        // Card must NOT attach `ticket_id`, while preserving product/project/comms metadata.
        let card_rec = backend
            .get_decision_card_record(&org_id, &card_id)
            .await
            .unwrap()
            .expect("card exists");
        assert_eq!(
            card_rec.card.ticket_id(),
            None,
            "room tool approval card must decouple from ticket workflow with ticket_id=None"
        );
        assert_eq!(card_rec.card.project_id(), Some(&proj_id));
        assert_eq!(card_rec.inbox_metadata["comms_approval"], true);
        assert_eq!(card_rec.inbox_metadata["comms_room_id"], room_id.as_str());

        let (st, res) = json_request(
            &app,
            Method::POST,
            &format!("/api/v1/comms/rooms/{room_id}/approvals/{card_id}/resolve"),
            &owner_bearer,
            Some(json!({ "approve": approve, "note": format!("owner {case_label}") })),
        )
        .await;
        assert_eq!(st, StatusCode::OK, "resolve failed: {res}");

        // Verify the linked blocked ticket's workflow stage and blocker are COMPLETELY untouched!
        let ticket_after = backend
            .get_ticket(&org_id, &blocked_ticket_id)
            .await
            .unwrap()
            .expect("ticket still exists");
        assert_eq!(
            ticket_after.workflow.stage(),
            TicketStage::Blocked,
            "linked blocked ticket must stay Blocked after room approval {case_label}"
        );
        assert_eq!(
            ticket_after.workflow.blocker(),
            Some(&initial_blocker),
            "linked ticket blocker metadata must remain untouched after room approval {case_label}"
        );
    }

    // Verify NO rejection hold was placed on the blocked ticket by resolving a genuine
    // ticket-linked blocker card and confirming the ticket unblocks cleanly to InProgress!
    let real_blocker_card_id = DecisionCardId::new("card_real_ticket_blocker").unwrap();
    let real_blocker_card = DecisionCard::new(
        real_blocker_card_id.clone(),
        org_id.clone(),
        prod_id.clone(),
        "Real Ticket Blocker",
        DecisionCardKind::ClarificationQuestion {
            question: "Confirm security review passed?".to_string(),
            options: vec!["Passed".to_string()],
        },
    )
    .unwrap()
    .with_context(Some(proj_id.clone()), Some(blocked_ticket_id.clone()), None)
    .unwrap();
    backend
        .create_decision_card_with_metadata(&real_blocker_card, &json!({}))
        .await
        .unwrap();
    let (st, res) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/inbox/{real_blocker_card_id}/resolve"),
        &owner_bearer,
        Some(json!({ "action": "choose_alternative", "selected_option": "Passed" })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "real blocker card resolve failed: {res}"
    );
    let ticket_final = backend
        .get_ticket(&org_id, &blocked_ticket_id)
        .await
        .unwrap()
        .expect("ticket exists");
    assert_eq!(
        ticket_final.workflow.stage(),
        TicketStage::InProgress,
        "rejecting a room tool approval must NOT place a rejection hold on the linked ticket"
    );
}

#[tokio::test]
async fn stale_turn_recovery_cancels_orphaned_pending_comms_approval_cards_and_blocks_late_approve()
{
    use dispatch_core::{
        ActionType, CommsTurnStatus, DecisionCard, DecisionCardId, DecisionCardKind, Product,
        ProductStatus, RoomMessageId,
    };
    use dispatch_server::owner::backend::{EnqueueCommsTurnInput, OwnerBackend};
    use dispatch_server::owner::comms_engine::CommsRuntimeEngine;

    // Part A: `fail_stale_running_comms_turn_if_expired` inside `drain_room_turns` cancels the
    // orphaned turn's pending `comms_approval` Inbox card so a later Approve cannot emit
    // `approved: true` for the failed turn.
    let (config, auth, owner_bearer) = setup_test_owner_auth("stale_orphan_card").await;
    let backend = Arc::new(InMemoryOwnerBackend::new());
    let org_id = OrgId::new("org_stale_orphan_card").unwrap();
    backend
        .seed_organization(
            Organization::new(org_id.clone(), "Stale Orphan Org", "stale-orphan-org").unwrap(),
        )
        .await
        .unwrap();
    let prod_id = ProductId::new("prod_stale_orphan_card").unwrap();
    backend
        .seed_product(
            Product::new(
                prod_id.clone(),
                org_id.clone(),
                "Stale Orphan Product",
                "stale-orphan",
                "",
                ProductStatus::Active,
            )
            .unwrap(),
        )
        .await;
    let team_id = TeamId::new("team_stale_orphan").unwrap();
    backend
        .seed_team(Team::new(team_id.clone(), org_id.clone(), "Team", "TM").unwrap())
        .await
        .unwrap();
    let dev_id = AgentId::new("agent_stale_orphan_1").unwrap();
    backend
        .seed_agent(
            Agent::new(
                dev_id.clone(),
                org_id.clone(),
                team_id,
                "Worker",
                "engineer",
                RuntimeKind::Codex,
            )
            .unwrap(),
        )
        .await
        .unwrap();

    let comms_engine = CommsRuntimeEngine::new()
        .with_turn_timeout(Duration::from_millis(80))
        .with_orphan_running_grace(Duration::ZERO);
    let mut state = AppState::with_auth(config, auth).with_owner_backend(backend.clone());
    state.comms_runtime = comms_engine.clone();
    let owner = state.owner.clone();
    let auth_svc = state.auth.clone();
    let ai_service = state.ai_chat.clone();
    let chat_runtime = state.chat_runtime.clone();
    let hosts = state.hosts.clone();
    let app = build_router(state).expect("build router");

    let (st, created) = json_request(
        &app,
        Method::POST,
        "/api/v1/comms/rooms",
        &owner_bearer,
        Some(json!({
            "title": "Stale Recovery Card Cancellation Room",
            "participant_agent_ids": [dev_id.as_str()],
            "product_id": prod_id.as_str(),
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "create room failed: {created}");
    let room_id = RoomId::new(created["room"]["id"].as_str().unwrap()).unwrap();

    // Seed an orphaned running turn (not in local `active_turns`) with an expired lease AND a
    // linked Pending `comms_approval` Decision Inbox card.
    let seed_msg_id = RoomMessageId::new("rmsg_orphan_seed_1").unwrap();
    let orphan_turn_id = RoomTurnId::new("rturn_orphan_card_1").unwrap();
    backend
        .enqueue_comms_turns(&[EnqueueCommsTurnInput {
            id: orphan_turn_id.clone(),
            org_id: org_id.clone(),
            room_id: room_id.clone(),
            triggered_by_message_id: seed_msg_id,
            target_agent_id: dev_id.clone(),
        }])
        .await
        .unwrap();
    let _ = backend
        .claim_next_queued_comms_turn(&org_id, &room_id)
        .await
        .unwrap();

    let orphan_card_id = DecisionCardId::new("card_orphan_stale_1").unwrap();
    let orphan_card = DecisionCard::new(
        orphan_card_id.clone(),
        org_id.clone(),
        prod_id.clone(),
        "Orphaned room approval",
        DecisionCardKind::PlanActionApproval {
            summary: "Run guarded command".to_string(),
            action: ActionType::RunTests,
            target_environment: None,
            repository: Some(dispatch_core::RepoIdentifier::parse("acme/core").unwrap()),
        },
    )
    .unwrap()
    .with_context(None, None, Some(dev_id.clone()))
    .unwrap();
    backend
        .create_decision_card_with_metadata(
            &orphan_card,
            &json!({
                "source": "agent_comms_room",
                "comms_approval": true,
                "comms_room_id": room_id.as_str(),
                "comms_turn_id": orphan_turn_id.as_str(),
                "comms_agent_id": dev_id.as_str(),
            }),
        )
        .await
        .unwrap();

    // Wait past the short 80ms lease timeout, then trigger room drain.
    tokio::time::sleep(Duration::from_millis(120)).await;
    comms_engine.ensure_room_worker(
        owner.clone(),
        auth_svc.clone(),
        ai_service.clone(),
        chat_runtime.clone(),
        hosts.clone(),
        org_id.clone(),
        room_id.clone(),
    );

    // Wait until the orphaned running turn transitions to `Failed`.
    let mut recovered = false;
    for _ in 0..80 {
        let turns = backend.list_comms_turns(&org_id, &room_id).await.unwrap();
        if turns
            .iter()
            .any(|t| t.id == orphan_turn_id && t.status == CommsTurnStatus::Failed)
        {
            recovered = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(recovered, "expired orphaned turn must be marked Failed");

    // Verify the orphaned pending Inbox card was atomically cancelled and `approval_resolved`
    // (`approved: false, resolution: "cancelled"`) was persisted on the room stream.
    let card_after = backend
        .get_decision_card_record(&org_id, &orphan_card_id)
        .await
        .unwrap()
        .expect("card exists");
    assert!(
        !card_after.card.is_pending(),
        "stale-turn recovery must cancel the orphaned Pending comms_approval card"
    );

    let events = backend
        .list_comms_events(&org_id, &room_id, 0)
        .await
        .unwrap();
    assert!(
        events.iter().any(|ev| {
            ev.event_type == "approval_resolved"
                && ev.payload_json["decision_card_id"] == orphan_card_id.as_str()
                && ev.payload_json["approved"] == false
                && ev.payload_json["resolution"] == "cancelled"
        }),
        "stale-turn recovery must emit approval_resolved(cancelled) for orphaned card; events={events:?}"
    );

    // A later owner Approve against `/api/v1/inbox/{id}/resolve` MUST fail with 409 Conflict
    // and NEVER emit `approved: true`!
    let (st_late, _) = json_request(
        &app,
        Method::POST,
        &format!("/api/v1/inbox/{orphan_card_id}/resolve"),
        &owner_bearer,
        Some(json!({ "action": "accept" })),
    )
    .await;
    assert_eq!(
        st_late,
        StatusCode::CONFLICT,
        "late Approve on recovered orphan card must fail with 409 Conflict"
    );
    let events_after_late = backend
        .list_comms_events(&org_id, &room_id, 0)
        .await
        .unwrap();
    assert!(
        !events_after_late.iter().any(|ev| {
            ev.event_type == "approval_resolved"
                && ev.payload_json["decision_card_id"] == orphan_card_id.as_str()
                && ev.payload_json["approved"] == true
        }),
        "late Approve must never emit approved=true for a recovered failed turn"
    );

    // Part B: startup `recover_stale_turns` ALSO cancels orphaned pending `comms_approval` cards!
    let restart_turn_id = RoomTurnId::new("rturn_orphan_restart_2").unwrap();
    backend
        .enqueue_comms_turns(&[EnqueueCommsTurnInput {
            id: restart_turn_id.clone(),
            org_id: org_id.clone(),
            room_id: room_id.clone(),
            triggered_by_message_id: RoomMessageId::new("rmsg_orphan_seed_2").unwrap(),
            target_agent_id: dev_id.clone(),
        }])
        .await
        .unwrap();
    let _ = backend
        .claim_next_queued_comms_turn(&org_id, &room_id)
        .await
        .unwrap();

    let restart_card_id = DecisionCardId::new("card_orphan_restart_2").unwrap();
    let restart_card = DecisionCard::new(
        restart_card_id.clone(),
        org_id.clone(),
        prod_id.clone(),
        "Restart orphaned approval",
        DecisionCardKind::PlanActionApproval {
            summary: "Run command before restart".to_string(),
            action: ActionType::RunTests,
            target_environment: None,
            repository: Some(dispatch_core::RepoIdentifier::parse("acme/core").unwrap()),
        },
    )
    .unwrap()
    .with_context(None, None, Some(dev_id.clone()))
    .unwrap();
    backend
        .create_decision_card_with_metadata(
            &restart_card,
            &json!({
                "source": "agent_comms_room",
                "comms_approval": true,
                "comms_room_id": room_id.as_str(),
                "comms_turn_id": restart_turn_id.as_str(),
                "comms_agent_id": dev_id.as_str(),
            }),
        )
        .await
        .unwrap();

    let recovered_count = comms_engine
        .recover_stale_turns(&owner, &auth_svc, &ai_service, &chat_runtime, &hosts)
        .await
        .unwrap();
    assert_eq!(recovered_count, 1);

    let restart_card_after = backend
        .get_decision_card_record(&org_id, &restart_card_id)
        .await
        .unwrap()
        .expect("restart card exists");
    assert!(
        !restart_card_after.card.is_pending(),
        "startup recover_stale_turns must cancel orphaned Pending comms_approval card"
    );
    let restart_events = backend
        .list_comms_events(&org_id, &room_id, 0)
        .await
        .unwrap();
    assert!(
        restart_events.iter().any(|ev| {
            ev.event_type == "approval_resolved"
                && ev.payload_json["decision_card_id"] == restart_card_id.as_str()
                && ev.payload_json["approved"] == false
                && ev.payload_json["resolution"] == "cancelled"
        }),
        "startup recover_stale_turns must emit approval_resolved(cancelled)"
    );
}

#[tokio::test]
async fn renew_comms_turn_lease_returns_false_after_room_paused_or_closed() {
    use dispatch_core::{CommsRoomKind, CommsRoomStatus, RoomMessageId};
    use dispatch_server::owner::backend::{
        ClaimNextCommsTurnResult, CommsParticipantRecord, CommsRoomRecord, EnqueueCommsTurnInput,
        NewCommsRoomInput, OwnerBackend,
    };

    for non_active_status in [CommsRoomStatus::Paused, CommsRoomStatus::Closed] {
        let backend = InMemoryOwnerBackend::new();
        let org_id = OrgId::new("org_lease_guard").unwrap();
        backend
            .seed_organization(
                Organization::new(org_id.clone(), "Lease Guard Org", "lease-guard-org").unwrap(),
            )
            .await
            .unwrap();
        let team_id = TeamId::new("team_lease_guard").unwrap();
        backend
            .seed_team(Team::new(team_id.clone(), org_id.clone(), "Team", "TM").unwrap())
            .await
            .unwrap();
        let room_id = RoomId::new("room_lease_guard").unwrap();
        let turn_id = RoomTurnId::new("rturn_lease_guard").unwrap();
        let agent_id = AgentId::new("agent_lease_guard").unwrap();
        backend
            .seed_agent(
                Agent::new(
                    agent_id.clone(),
                    org_id.clone(),
                    team_id,
                    "Worker",
                    "engineer",
                    RuntimeKind::Codex,
                )
                .unwrap(),
            )
            .await
            .unwrap();
        let now = Utc::now();

        backend
            .create_comms_room(&NewCommsRoomInput {
                room: CommsRoomRecord {
                    id: room_id.clone(),
                    org_id: org_id.clone(),
                    title: "Lease guard room".to_string(),
                    topic: "Verify lease renewal stops after room pause or close".to_string(),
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
                    turn_limit: DEFAULT_COMMS_ROOM_TURN_LIMIT,
                    escalation_card_id: None,
                    created_at: now,
                    updated_at: now,
                    closed_at: None,
                },
                participants: vec![CommsParticipantRecord {
                    room_id: room_id.clone(),
                    agent_id: agent_id.clone(),
                    org_id: org_id.clone(),
                    invited_by_agent_id: None,
                    invited_by_owner: true,
                    joined_at: now,
                }],
            })
            .await
            .unwrap();

        backend
            .enqueue_comms_turns(&[EnqueueCommsTurnInput {
                id: turn_id.clone(),
                org_id: org_id.clone(),
                room_id: room_id.clone(),
                triggered_by_message_id: RoomMessageId::new("rmsg_lease_guard_1").unwrap(),
                target_agent_id: agent_id,
            }])
            .await
            .unwrap();

        let claimed = backend
            .claim_next_queued_comms_turn(&org_id, &room_id)
            .await
            .unwrap();
        assert!(
            matches!(claimed, ClaimNextCommsTurnResult::Claimed { .. }),
            "queued turn must be claimed"
        );

        assert!(
            backend
                .renew_comms_turn_lease(
                    &org_id,
                    &room_id,
                    &turn_id,
                    Utc::now() + ChronoDuration::seconds(60),
                )
                .await
                .unwrap(),
            "lease renewal must succeed while room is active"
        );

        backend
            .pause_comms_room(
                &org_id,
                &room_id,
                non_active_status,
                "transitioned by peer replica",
                None,
            )
            .await
            .unwrap()
            .expect("room exists");

        assert!(
            !backend
                .renew_comms_turn_lease(
                    &org_id,
                    &room_id,
                    &turn_id,
                    Utc::now() + ChronoDuration::seconds(90),
                )
                .await
                .unwrap(),
            "lease renewal must fail closed when room status is {non_active_status:?}"
        );
    }
}

// ---------------------------------------------------------------------------
// Inline `ask_question`, Originating `/chat` Return Bridge & `/inbox` Triage
// ---------------------------------------------------------------------------

#[tokio::test]
async fn inline_chat_ask_question_inbox_projection_answer_and_dismiss_flow() {
    let h = setup_comms_harness().await;

    // 1. Create a workspace-scoped `/chat` session (`product_id: None`) to verify workspace
    //    chats project cleanly into `/inbox` and `/dashboard`.
    let (st, created_session) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/chat/sessions",
        &h.owner_bearer,
        Some(json!({
            "org_id": h.org_id,
            "agent_id": h.lead_a_id,
            "scope_kind": "workspace",
            "title": "Workspace Planning"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let session_id =
        ChatSessionId::new(created_session["session"]["id"].as_str().unwrap()).unwrap();
    let turn_id = ChatTurnId::new("turn_inline_chat_1").unwrap();

    // Issue a cryptographically chat-bound worker token for `(session_id, turn_id)`.
    let chat_token = h
        .state
        .auth
        .issue_chat_turn_worker_token(
            h.org_id.clone(),
            h.lead_a_id.clone(),
            session_id.clone(),
            turn_id.clone(),
            Some("chat-test".to_string()),
            Some(600),
        )
        .await
        .unwrap();

    // 2. Worker asks 2 structured inline questions -> immediate 201 `awaiting_owner_answer`.
    let (st, ask_resp) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/questions",
        chat_token.bearer_token.expose(),
        Some(json!({
            "title": "Architecture choices",
            "context": "Before implementing, confirm caching and rollout.",
            "chat_session_id": session_id,
            "questions": [
                {
                    "header": "Cache",
                    "prompt": "Which cache backend should we use?",
                    "multi_select": false,
                    "allow_custom": false,
                    "options": [
                        { "label": "Redis", "description": "Managed cluster", "recommended": true },
                        { "label": "In-memory", "description": "Single node" }
                    ]
                },
                {
                    "header": "Targets",
                    "prompt": "Which environments should receive this?",
                    "multi_select": true,
                    "allow_custom": true,
                    "options": [
                        { "label": "Staging" },
                        { "label": "Production" }
                    ]
                }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "ask_resp={ask_resp}");
    let question_id = ask_resp["question_id"].as_str().unwrap().to_string();
    assert_eq!(ask_resp["status"], "awaiting_owner_answer");
    assert_eq!(ask_resp["source_kind"], "chat");
    assert_eq!(ask_resp["chat_session_id"], session_id.as_str());
    assert!(ask_resp["comms_room_id"].is_null());

    // 3. `GET /api/v1/chat/sessions/{id}` exposes `questions` and `pending_question_count == 1`.
    let (st, chat_detail) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/chat/sessions/{}", session_id.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(chat_detail["session"]["pending_question_count"], 1);
    assert_eq!(chat_detail["session"]["needs_attention"], true);
    let chat_questions = chat_detail["questions"].as_array().unwrap();
    assert_eq!(chat_questions.len(), 1);
    assert_eq!(chat_questions[0]["id"], question_id);
    assert_eq!(chat_questions[0]["questions"][0]["id"], "q1");
    assert_eq!(
        chat_questions[0]["questions"][0]["options"][0]["id"],
        "opt1"
    );
    assert_eq!(chat_questions[0]["questions"][1]["id"], "q2");

    // 4. `GET /api/v1/inbox` projects the workspace-scoped `/chat` question with deep-link URL
    //    and `GET /api/v1/dashboard` matches counts with zero double-counting.
    let (st, inbox) = json_request(
        &h.app,
        Method::GET,
        "/api/v1/inbox?status=pending",
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(inbox["pending_count"], 1);
    let cards = inbox["cards"].as_array().unwrap();
    assert_eq!(cards.len(), 1);
    assert_eq!(cards[0]["source_kind"], "chat");
    assert_eq!(cards[0]["chat_session_id"], session_id.as_str());
    assert_eq!(cards[0]["question_id"], question_id);
    assert_eq!(
        cards[0]["deep_link_url"],
        format!(
            "/chat?session={}&question={}",
            session_id.as_str(),
            question_id
        )
    );

    let (st, dashboard) = json_request(
        &h.app,
        Method::GET,
        "/api/v1/dashboard",
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(dashboard["attention"]["pending_questions"], 1);
    assert_eq!(dashboard["attention"]["total_attention_count"], 1);

    // 5. Validation errors on `POST /api/v1/questions/{id}/answer`:
    //    - multi-select on single-select prompt -> 400
    //    - custom_text on allow_custom == false -> 400
    //    - unknown option id -> 400
    for bad_payload in [
        json!({
            "answers": [
                { "question_id": "q1", "selected_option_ids": ["opt1", "opt2"] },
                { "question_id": "q2", "selected_option_ids": ["opt1"] }
            ]
        }),
        json!({
            "answers": [
                { "question_id": "q1", "selected_option_ids": [], "custom_text": "Memcached" },
                { "question_id": "q2", "selected_option_ids": ["opt1"] }
            ]
        }),
        json!({
            "answers": [
                { "question_id": "q1", "selected_option_ids": ["opt999"] },
                { "question_id": "q2", "selected_option_ids": ["opt1"] }
            ]
        }),
    ] {
        let (st, _) = json_request(
            &h.app,
            Method::POST,
            &format!("/api/v1/questions/{question_id}/answer"),
            &h.owner_bearer,
            Some(bad_payload),
        )
        .await;
        assert_eq!(st, StatusCode::BAD_REQUEST);
    }

    // 6. Valid answer marks question `answered`, enqueues a follow-up chat turn, and clears inbox.
    let (st, answered) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/questions/{question_id}/answer"),
        &h.owner_bearer,
        Some(json!({
            "answers": [
                { "question_id": "q1", "selected_option_ids": ["opt1"] },
                { "question_id": "q2", "selected_option_ids": ["opt1", "opt2"], "custom_text": "Start with canary" }
            ],
            "note": "Keep rollout safe"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "answered={answered}");
    assert_eq!(answered["status"], "answered");
    assert_eq!(answered["answer_note"], "Keep rollout safe");

    // Answering a second time returns `409 Conflict`.
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/questions/{question_id}/answer"),
        &h.owner_bearer,
        Some(json!({
            "answers": [
                { "question_id": "q1", "selected_option_ids": ["opt1"] },
                { "question_id": "q2", "selected_option_ids": ["opt1"] }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    // Follow-up turn was enqueued in `/chat` containing the formatted answers.
    let (st, turns_resp) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/chat/sessions/{}/turns", session_id.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        !turns_resp["turns"].as_array().unwrap().is_empty(),
        "answering inline chat question must enqueue a follow-up turn"
    );

    let (st, chat_after) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/chat/sessions/{}", session_id.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(chat_after["session"]["pending_question_count"], 0);
    let msgs = chat_after["messages"].as_array().unwrap();
    assert!(
        msgs.iter().any(|m| {
            let c = m["content"].as_str().unwrap_or("");
            c.contains("Owner answered: Architecture choices")
                && c.contains("Redis")
                && c.contains("Start with canary")
                && c.contains("Keep rollout safe")
        }),
        "formatted owner answers must be appended into chat messages: {msgs:?}"
    );

    // Verify `question_requested` and `question_answered` events persisted on chat session.
    let (st, events_resp) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/chat/sessions/{}/events", session_id.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let ev_types: Vec<&str> = events_resp["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|e| e["event_type"].as_str())
        .collect();
    assert!(ev_types.contains(&"question_requested"));
    assert!(ev_types.contains(&"question_answered"));

    // 7. Ask a second question and dismiss it via `POST /api/v1/questions/{id}/dismiss`.
    let (st, ask_resp2) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/questions",
        chat_token.bearer_token.expose(),
        Some(json!({
            "title": "Optional cleanup",
            "questions": [{ "prompt": "Should we clean legacy files?" }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let qid2 = ask_resp2["question_id"].as_str().unwrap().to_string();

    let (st, dismissed) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/questions/{qid2}/dismiss"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(dismissed["status"], "dismissed");

    // Dismissing again returns 409 Conflict.
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/questions/{qid2}/dismiss"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);
}

#[tokio::test]
async fn chat_originated_comms_room_ask_question_and_escalate_bridge_into_chat_and_dedupe_inbox() {
    let h = setup_comms_harness().await;

    // Create originating `/chat` session owned by `lead_a_id`.
    let (st, created_session) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/chat/sessions",
        &h.owner_bearer,
        Some(json!({
            "org_id": h.org_id,
            "agent_id": h.lead_a_id,
            "scope_kind": "workspace",
            "title": "Origin Chat Session"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let origin_sid =
        ChatSessionId::new(created_session["session"]["id"].as_str().unwrap()).unwrap();

    // Open a comms room linked to `origin_sid`.
    let (st, opened) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "title": "API Contract Review",
            "topic": "Align on versioning",
            "participant_agent_ids": [h.ic_a1_id],
            "initial_message": "Reviewing API versioning with Alpha team.",
            "parent_chat_session_id": origin_sid
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "opened={opened}");
    let room_id = RoomId::new(opened["room"]["id"].as_str().unwrap()).unwrap();

    // Issue a room-scoped worker token for `ic_a1_id`.
    let room_turn_id = RoomTurnId::new("rturn_q_bridge_1").unwrap();
    let room_token = h
        .state
        .auth
        .issue_comms_turn_worker_token(
            h.org_id.clone(),
            h.ic_a1_id.clone(),
            room_id.clone(),
            room_turn_id,
            Some("comms-q".to_string()),
            Some(600),
        )
        .await
        .unwrap();

    // Part A: `ask_question` from `/comms` room stays strictly in `/comms` + `/inbox` (NEVER
    // bridged into originating `/chat`) and pauses the room.
    let (st, ask_resp) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/questions",
        room_token.bearer_token.expose(),
        Some(json!({
            "title": "Versioning scheme",
            "room_id": room_id,
            "questions": [{
                "prompt": "Header or URL versioning?",
                "options": [
                    { "label": "URL prefix", "recommended": true },
                    { "label": "HTTP header" }
                ]
            }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "ask_resp={ask_resp}");
    let qid_a = ask_resp["question_id"].as_str().unwrap().to_string();
    assert_eq!(ask_resp["source_kind"], "comms");
    assert_eq!(ask_resp["comms_room_id"], room_id.as_str());
    assert!(
        ask_resp["chat_session_id"].is_null(),
        "comms room question must never bind chat_session_id: {ask_resp}"
    );

    // Verify room transitioned to `needs_owner_input`, exposes `questions` & `pending_question_count == 1`.
    let (st, room_detail) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{}", room_id.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(room_detail["room"]["status"], "needs_owner_input");
    assert_eq!(room_detail["room"]["pending_question_count"], 1);
    assert_eq!(room_detail["questions"].as_array().unwrap().len(), 1);
    assert!(
        room_detail["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["event_type"] == "question_requested")
    );

    // Verify originating `/chat` did NOT receive `question_requested`, has 0 pending questions,
    // `needs_attention == false`, and an empty `questions` list.
    let (st, chat_detail) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/chat/sessions/{}", origin_sid.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(chat_detail["session"]["pending_question_count"], 0);
    assert_eq!(chat_detail["session"]["needs_attention"], false);
    assert!(
        chat_detail["questions"].as_array().unwrap().is_empty(),
        "origin /chat must not include /comms room questions: {chat_detail}"
    );
    let (st, chat_events_a) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/chat/sessions/{}/events", origin_sid.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        !chat_events_a["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| matches!(
                e["event_type"].as_str(),
                Some("question_requested" | "question_answered")
            )),
        "origin /chat must not emit question events for /comms room questions: {chat_events_a}"
    );

    // Verify `/inbox` links straight to `/comms?room=<room_id>&question=<qid_a>` (NOT `/chat`).
    let (st, inbox_a) = json_request(
        &h.app,
        Method::GET,
        "/api/v1/inbox?status=pending",
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(inbox_a["pending_count"], 1);
    assert_eq!(inbox_a["cards"][0]["source_kind"], "comms");
    assert!(inbox_a["cards"][0]["chat_session_id"].is_null());
    assert_eq!(
        inbox_a["cards"][0]["deep_link_url"],
        format!("/comms?room={}&question={qid_a}", room_id.as_str())
    );

    // Answer the comms question -> room resumes to `active` and posts the owner's answer!
    let (st, ans_a) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/questions/{qid_a}/answer"),
        &h.owner_bearer,
        Some(json!({
            "answers": [{ "question_id": "q1", "selected_option_ids": ["opt1"] }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "ans_a={ans_a}");
    assert_eq!(ans_a["status"], "answered");

    let settled = wait_until_turns_settled(&h, &room_id).await;
    assert_eq!(settled["room"]["status"], "active");
    assert_eq!(settled["room"]["pending_question_count"], 0);
    assert!(
        settled["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["sender_kind"] == "owner"
                && m["content"].as_str().unwrap_or("").contains("URL prefix"))
    );

    // Part B: `escalate_to_owner` from `/comms` room creates BOTH DecisionCard AND structured
    // `agent_question` with `recommended_option`, stays in `/comms` + `/inbox` (NOT origin
    // `/chat`), and is DEDUPED in `/inbox`!
    let (st, esc_resp) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{}/escalate", room_id.as_str()),
        room_token.bearer_token.expose(),
        Some(json!({
            "reason": "Need owner sign-off on deprecation window",
            "question": "How long should v1 remain supported?",
            "options": ["90 days", "180 days"],
            "recommended_option": "180 days"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "esc_resp={esc_resp}");
    let esc_card_id = esc_resp["escalation_card_id"].as_str().unwrap().to_string();

    let (st, inbox_b) = json_request(
        &h.app,
        Method::GET,
        "/api/v1/inbox?status=pending",
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    // Zero double-counting: 1 card (not 2!).
    assert_eq!(inbox_b["pending_count"], 1, "inbox_b={inbox_b}");
    assert_eq!(inbox_b["cards"].as_array().unwrap().len(), 1);
    let esc_inbox_card = &inbox_b["cards"][0];
    assert_eq!(esc_inbox_card["id"], esc_card_id);
    assert_eq!(esc_inbox_card["source_kind"], "comms");
    assert!(esc_inbox_card["chat_session_id"].is_null());
    let qid_b = esc_inbox_card["question_id"].as_str().unwrap().to_string();
    assert_eq!(
        esc_inbox_card["deep_link_url"],
        format!("/comms?room={}&question={qid_b}", room_id.as_str())
    );

    // Dashboard attention also has zero double-counting (1 pending decision, 0 extra pending_questions).
    let (st, dash_b) = json_request(
        &h.app,
        Method::GET,
        "/api/v1/dashboard",
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(dash_b["attention"]["pending_decisions"], 1);
    assert_eq!(dash_b["attention"]["pending_questions"], 0);
    assert_eq!(dash_b["attention"]["total_attention_count"], 1);

    // Verify recommended option flag persisted on the escalation's `agent_question` in `/comms`,
    // and origin `/chat` remains completely untouched.
    let (st, room_b) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{}", room_id.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let q_b = room_b["questions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|q| q["id"] == qid_b)
        .expect("escalation question surfaced in /comms room");
    assert!(q_b["chat_session_id"].is_null());
    assert_eq!(q_b["questions"][0]["options"][0]["recommended"], false);
    assert_eq!(q_b["questions"][0]["options"][1]["recommended"], true);

    let (st, chat_b) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/chat/sessions/{}", origin_sid.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(chat_b["session"]["pending_question_count"], 0);
    assert_eq!(chat_b["session"]["needs_attention"], false);
    assert!(chat_b["questions"].as_array().unwrap().is_empty());

    // Answer the escalation via `POST /api/v1/questions/{qid_b}/answer`: resolves BOTH the
    // `agent_question` and the linked `DecisionCard`, resumes the room cleanly, with NO double-posting.
    let (st, ans_b) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/questions/{qid_b}/answer"),
        &h.owner_bearer,
        Some(json!({
            "answers": [{ "question_id": "q1", "selected_option_ids": ["opt2"] }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "ans_b={ans_b}");
    assert_eq!(ans_b["status"], "answered");

    let settled_b = wait_until_turns_settled(&h, &room_id).await;
    assert_eq!(settled_b["room"]["status"], "active");
    let owner_180_msgs = settled_b["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|m| {
            m["sender_kind"] == "owner" && m["content"].as_str().unwrap_or("").contains("180 days")
        })
        .count();
    assert_eq!(
        owner_180_msgs, 1,
        "owner answer must be delivered exactly once (no double delivery)"
    );

    let (st, inbox_after) = json_request(
        &h.app,
        Method::GET,
        "/api/v1/inbox?status=pending",
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(inbox_after["pending_count"], 0);

    // Part C: Reverse sync — escalate again and resolve via legacy `POST /api/v1/inbox/{card_id}/resolve`
    // and verify the linked `agent_question` is also marked `answered` in `/comms` while origin
    // `/chat` still has zero room question events or entries.
    let (st, esc_resp2) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{}/escalate", room_id.as_str()),
        room_token.bearer_token.expose(),
        Some(json!({
            "reason": "Need owner choice on docs format",
            "question": "Markdown or OpenAPI guide?",
            "options": ["Markdown", "OpenAPI guide"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let esc_card_2 = esc_resp2["escalation_card_id"]
        .as_str()
        .unwrap()
        .to_string();

    let (st, resolved_legacy) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/inbox/{esc_card_2}/resolve"),
        &h.owner_bearer,
        Some(json!({
            "action": "choose_alternative",
            "selected_option": "Markdown"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "resolved_legacy={resolved_legacy}");

    let (st, room_after_legacy) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{}", room_id.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(room_after_legacy["room"]["pending_question_count"], 0);
    assert!(
        room_after_legacy["questions"]
            .as_array()
            .unwrap()
            .iter()
            .all(|q| q["status"] == "answered"),
        "legacy inbox resolution must sync linked agent_question status to answered"
    );

    let (st, chat_after_legacy) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/chat/sessions/{}", origin_sid.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(chat_after_legacy["session"]["pending_question_count"], 0);
    assert_eq!(chat_after_legacy["session"]["needs_attention"], false);
    assert!(
        chat_after_legacy["questions"]
            .as_array()
            .unwrap()
            .is_empty()
    );

    let (st, chat_events_final) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/chat/sessions/{}/events", origin_sid.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        !chat_events_final["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| matches!(
                e["event_type"].as_str(),
                Some("question_requested" | "question_answered")
            )),
        "origin /chat must never receive question events for /comms room questions: {chat_events_final}"
    );
}

#[tokio::test]
async fn chat_originated_comms_room_close_bridges_event_and_followup_turn_to_origin_chat() {
    let h = setup_comms_harness().await;

    // 1. Active origin `/chat` session.
    let (st, created_session) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/chat/sessions",
        &h.owner_bearer,
        Some(json!({
            "org_id": h.org_id,
            "agent_id": h.lead_a_id,
            "scope_kind": "workspace",
            "title": "Close Bridge Origin"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let origin_sid =
        ChatSessionId::new(created_session["session"]["id"].as_str().unwrap()).unwrap();

    let (st, opened) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "title": "Migration Check",
            "participant_agent_ids": [h.ic_a1_id],
            "initial_message": "Validating migration safety.",
            "parent_chat_session_id": origin_sid
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(opened["room"]["id"].as_str().unwrap()).unwrap();

    // 2. Worker closes the room with a summary.
    let (st, closed) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{}/close", room_id.as_str()),
        &h.tokens[&h.ic_a1_id],
        Some(json!({
            "summary": "All schema constraints verified and ready for rollout."
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "closed={closed}");
    assert_eq!(closed["room"]["status"], "closed");

    // 3. Origin `/chat` received `comms_room_closed` event AND a follow-up report-back turn!
    let (st, events_resp) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/chat/sessions/{}/events", origin_sid.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let closed_ev = events_resp["events"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["event_type"] == "comms_room_closed")
        .expect("origin /chat must receive comms_room_closed event");
    assert_eq!(closed_ev["payload"]["room_id"], room_id.as_str());
    assert_eq!(closed_ev["payload"]["title"], "Migration Check");
    assert_eq!(
        closed_ev["payload"]["summary"],
        "All schema constraints verified and ready for rollout."
    );

    let (st, turns_resp) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/chat/sessions/{}/turns", origin_sid.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let turns = turns_resp["turns"].as_array().unwrap();
    assert_eq!(
        turns.len(),
        1,
        "closing a chat-originated room must enqueue exactly 1 follow-up report-back turn"
    );

    let (st, chat_detail) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/chat/sessions/{}", origin_sid.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let bridge_msg = chat_detail["messages"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| {
            let c = m["content"].as_str().unwrap_or("");
            c.contains(room_id.as_str())
                && c.contains("Migration Check")
                && c.contains("All schema constraints verified")
        });
    assert!(
        bridge_msg.is_some(),
        "origin /chat must contain structured close bridge prompt"
    );

    // 4. Closing a second room whose origin `/chat` is archived succeeds cleanly without error.
    let (st, archived_session) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/chat/sessions",
        &h.owner_bearer,
        Some(json!({
            "org_id": h.org_id,
            "agent_id": h.lead_a_id,
            "scope_kind": "workspace",
            "title": "Soon Archived"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let archived_sid =
        ChatSessionId::new(archived_session["session"]["id"].as_str().unwrap()).unwrap();

    let (st, opened2) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "title": "Archived Origin Room",
            "participant_agent_ids": [h.ic_a1_id],
            "initial_message": "Testing archived origin handling.",
            "parent_chat_session_id": archived_sid
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id2 = RoomId::new(opened2["room"]["id"].as_str().unwrap()).unwrap();

    let (st, _) = json_request(
        &h.app,
        Method::PATCH,
        &format!("/api/v1/chat/sessions/{}", archived_sid.as_str()),
        &h.owner_bearer,
        Some(json!({ "status": "archived" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, closed2) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{}/close", room_id2.as_str()),
        &h.tokens[&h.ic_a1_id],
        Some(json!({ "summary": "Done cleanly." })),
    )
    .await;
    assert_eq!(
        st,
        StatusCode::OK,
        "close must not fail when origin chat is archived: {closed2}"
    );
    assert_eq!(closed2["room"]["status"], "closed");
}

#[tokio::test]
async fn worker_questions_enforces_strict_cryptographic_token_scope_isolation() {
    let h = setup_comms_harness().await;

    // Create two chat sessions and two comms rooms.
    let (st, s1) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/chat/sessions",
        &h.owner_bearer,
        Some(json!({ "org_id": h.org_id, "agent_id": h.lead_a_id, "scope_kind": "workspace", "title": "Chat 1" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let sid1 = ChatSessionId::new(s1["session"]["id"].as_str().unwrap()).unwrap();

    let (st, s2) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/chat/sessions",
        &h.owner_bearer,
        Some(json!({ "org_id": h.org_id, "agent_id": h.lead_a_id, "scope_kind": "workspace", "title": "Chat 2" })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let sid2 = ChatSessionId::new(s2["session"]["id"].as_str().unwrap()).unwrap();

    let (st, r1) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "title": "Room 1",
            "participant_agent_ids": [h.ic_a1_id],
            "initial_message": "Hello Room 1"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let rid1 = RoomId::new(r1["room"]["id"].as_str().unwrap()).unwrap();

    let (st, r2) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "title": "Room 2",
            "participant_agent_ids": [h.ic_a1_id],
            "initial_message": "Hello Room 2"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let rid2 = RoomId::new(r2["room"]["id"].as_str().unwrap()).unwrap();

    let chat_tok = h
        .state
        .auth
        .issue_chat_turn_worker_token(
            h.org_id.clone(),
            h.lead_a_id.clone(),
            sid1.clone(),
            ChatTurnId::new("turn_scope_1").unwrap(),
            None,
            Some(600),
        )
        .await
        .unwrap();

    let room_tok = h
        .state
        .auth
        .issue_comms_turn_worker_token(
            h.org_id.clone(),
            h.ic_a1_id.clone(),
            rid1.clone(),
            RoomTurnId::new("rturn_scope_1").unwrap(),
            None,
            Some(600),
        )
        .await
        .unwrap();

    // 1. Unscoped (ticket) worker token gets 403 Forbidden.
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/questions",
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "title": "Should fail",
            "chat_session_id": sid1,
            "questions": [{ "prompt": "Allowed?" }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 2. Chat-scoped token cannot ask in another chat session or target a comms room.
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/questions",
        chat_tok.bearer_token.expose(),
        Some(json!({
            "title": "Cross-session",
            "chat_session_id": sid2,
            "questions": [{ "prompt": "Leak?" }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, _) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/questions",
        chat_tok.bearer_token.expose(),
        Some(json!({
            "title": "Chat-to-room",
            "room_id": rid1,
            "questions": [{ "prompt": "Cross surface?" }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    // 3. Room-scoped token cannot ask in another room or target a chat session.
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/questions",
        room_tok.bearer_token.expose(),
        Some(json!({
            "title": "Cross-room",
            "room_id": rid2,
            "questions": [{ "prompt": "Wrong room?" }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, _) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/questions",
        room_tok.bearer_token.expose(),
        Some(json!({
            "title": "Room-to-chat",
            "chat_session_id": sid1,
            "questions": [{ "prompt": "Cross surface?" }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn chat_scoped_token_binds_open_room_parent_chat_session_id() {
    let h = setup_comms_harness().await;

    let (st, s_a) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/chat/sessions",
        &h.owner_bearer,
        Some(json!({
            "org_id": h.org_id,
            "agent_id": h.lead_a_id,
            "scope_kind": "workspace",
            "title": "Session A"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let sid_a = ChatSessionId::new(s_a["session"]["id"].as_str().unwrap()).unwrap();

    let (st, s_b) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/chat/sessions",
        &h.owner_bearer,
        Some(json!({
            "org_id": h.org_id,
            "agent_id": h.lead_a_id,
            "scope_kind": "workspace",
            "title": "Session B"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let sid_b = ChatSessionId::new(s_b["session"]["id"].as_str().unwrap()).unwrap();

    let chat_tok_a = h
        .state
        .auth
        .issue_chat_turn_worker_token(
            h.org_id.clone(),
            h.lead_a_id.clone(),
            sid_a.clone(),
            ChatTurnId::new("turn_bind_a").unwrap(),
            None,
            Some(600),
        )
        .await
        .unwrap();

    // Chat-scoped token for session A attempting to bind a room to session B (same agent) -> 403.
    let (st, err_body) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        chat_tok_a.bearer_token.expose(),
        Some(json!({
            "title": "Redirected Room",
            "participant_agent_ids": [h.ic_a1_id],
            "initial_message": "Attempting cross-session parent link.",
            "parent_chat_session_id": sid_b
        })),
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN, "err_body={err_body}");

    // Omitting `parent_chat_session_id` defaults automatically to the bound session A.
    let (st, opened) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        chat_tok_a.bearer_token.expose(),
        Some(json!({
            "title": "Default Bound Room",
            "participant_agent_ids": [h.ic_a1_id],
            "initial_message": "Opening from session A without explicit parent id."
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "opened={opened}");
    assert_eq!(opened["parent_chat_linked"], true);
    assert_eq!(opened["room"]["parent_chat_session_id"], sid_a.as_str());
}

#[tokio::test]
async fn dismissing_comms_and_escalated_questions_unblocks_room_clears_inbox_and_attention() {
    let h = setup_comms_harness().await;

    let (st, s) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/chat/sessions",
        &h.owner_bearer,
        Some(json!({
            "org_id": h.org_id,
            "agent_id": h.lead_a_id,
            "scope_kind": "workspace",
            "title": "Dismiss Origin Chat"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let origin_sid = ChatSessionId::new(s["session"]["id"].as_str().unwrap()).unwrap();

    let (st, opened) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "title": "Dismiss Reconciliation Room",
            "participant_agent_ids": [h.ic_a1_id],
            "initial_message": "Discussing rollout details.",
            "parent_chat_session_id": origin_sid
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(opened["room"]["id"].as_str().unwrap()).unwrap();

    let room_tok = h
        .state
        .auth
        .issue_comms_turn_worker_token(
            h.org_id.clone(),
            h.ic_a1_id.clone(),
            room_id.clone(),
            RoomTurnId::new("rturn_dismiss_1").unwrap(),
            None,
            Some(600),
        )
        .await
        .unwrap();

    // Part A: Dismissing a direct room `ask_question` unblocks the room and clears attention.
    let (st, ask_resp) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/questions",
        room_tok.bearer_token.expose(),
        Some(json!({
            "title": "Direct room question",
            "room_id": room_id,
            "questions": [{
                "prompt": "Enable canary flag?",
                "options": [{ "label": "Yes" }, { "label": "No" }]
            }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "ask_resp={ask_resp}");
    let qid_direct = ask_resp["question_id"].as_str().unwrap().to_string();

    let (st, dismissed_direct) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/questions/{qid_direct}/dismiss"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "dismissed_direct={dismissed_direct}");
    assert_eq!(dismissed_direct["status"], "dismissed");

    let (st, room_after_direct) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{}", room_id.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(room_after_direct["room"]["status"], "active");
    assert_eq!(room_after_direct["room"]["pending_question_count"], 0);
    assert!(
        room_after_direct["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["sender_kind"] == "owner"
                && m["content"]
                    .as_str()
                    .unwrap_or("")
                    .contains("Owner dismissed inline question")),
        "room should record concise dismissal note"
    );

    let (st, chat_after_direct) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/chat/sessions/{}", origin_sid.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(chat_after_direct["session"]["pending_question_count"], 0);
    assert_eq!(chat_after_direct["session"]["needs_attention"], false);

    // Part B: Dismissing an escalated room question resolves the linked DecisionCard,
    // unblocks the room, and clears origin `/chat` attention.
    let (st, esc_resp) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{}/escalate", room_id.as_str()),
        room_tok.bearer_token.expose(),
        Some(json!({
            "reason": "Need owner sign-off on batch size",
            "question": "Which batch size should we use?",
            "options": ["100 rows", "500 rows"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "esc_resp={esc_resp}");
    let esc_card_id = esc_resp["escalation_card_id"].as_str().unwrap().to_string();

    let (st, inbox_pending) = json_request(
        &h.app,
        Method::GET,
        "/api/v1/inbox?status=pending",
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(inbox_pending["pending_count"], 1);
    let qid_esc = inbox_pending["cards"][0]["question_id"]
        .as_str()
        .unwrap()
        .to_string();

    let (st, dismissed_esc) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/questions/{qid_esc}/dismiss"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "dismissed_esc={dismissed_esc}");
    assert_eq!(dismissed_esc["status"], "dismissed");

    let (st, room_after_esc) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{}", room_id.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(room_after_esc["room"]["status"], "active");
    assert!(room_after_esc["room"]["escalation_card_id"].is_null());

    let (st, inbox_after_dismiss) = json_request(
        &h.app,
        Method::GET,
        "/api/v1/inbox?status=pending",
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        inbox_after_dismiss["pending_count"], 0,
        "linked decision card must not remain pending after dismissal"
    );

    let (st, inbox_resolved) = json_request(
        &h.app,
        Method::GET,
        "/api/v1/inbox?status=resolved",
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let resolved_card = inbox_resolved["cards"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"] == esc_card_id)
        .expect("dismissed escalation card should appear in resolved inbox");
    assert!(
        resolved_card["resolution"]["note"]
            .as_str()
            .unwrap_or("")
            .contains("Owner dismissed inline question"),
        "resolved_card={resolved_card}"
    );

    let (st, chat_after_esc) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/chat/sessions/{}", origin_sid.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(chat_after_esc["session"]["pending_question_count"], 0);
    assert_eq!(chat_after_esc["session"]["needs_attention"], false);
}

#[tokio::test]
async fn answer_agent_question_rejects_oversized_formatted_payload_before_settling() {
    let h = setup_comms_harness().await;

    let (st, s) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/chat/sessions",
        &h.owner_bearer,
        Some(json!({
            "org_id": h.org_id,
            "agent_id": h.lead_a_id,
            "scope_kind": "workspace",
            "title": "Length Guard Session"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let sid = ChatSessionId::new(s["session"]["id"].as_str().unwrap()).unwrap();

    let chat_tok = h
        .state
        .auth
        .issue_chat_turn_worker_token(
            h.org_id.clone(),
            h.lead_a_id.clone(),
            sid.clone(),
            ChatTurnId::new("turn_len_guard").unwrap(),
            None,
            Some(600),
        )
        .await
        .unwrap();

    let (st, created_q) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/questions",
        chat_tok.bearer_token.expose(),
        Some(json!({
            "title": "Three detailed prompts",
            "chat_session_id": sid,
            "questions": [
                { "id": "q1", "prompt": "First detail?", "allow_custom": true, "options": [] },
                { "id": "q2", "prompt": "Second detail?", "allow_custom": true, "options": [] },
                { "id": "q3", "prompt": "Third detail?", "allow_custom": true, "options": [] }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "created_q={created_q}");
    let qid = created_q["question_id"].as_str().unwrap().to_string();

    let long_chunk = "a".repeat(3000);
    let (st, err_resp) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/questions/{qid}/answer"),
        &h.owner_bearer,
        Some(json!({
            "answers": [
                { "question_id": "q1", "selected_option_ids": [], "custom_text": long_chunk },
                { "question_id": "q2", "selected_option_ids": [], "custom_text": long_chunk },
                { "question_id": "q3", "selected_option_ids": [], "custom_text": long_chunk }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST, "err_resp={err_resp}");

    // Question must remain `pending` so a shorter answer succeeds without hitting 409 Conflict.
    let (st, chat_detail) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/chat/sessions/{}", sid.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(chat_detail["session"]["pending_question_count"], 1);
    assert_eq!(chat_detail["questions"][0]["status"], "pending");

    let (st, retry_resp) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/questions/{qid}/answer"),
        &h.owner_bearer,
        Some(json!({
            "answers": [
                { "question_id": "q1", "selected_option_ids": [], "custom_text": "Short 1" },
                { "question_id": "q2", "selected_option_ids": [], "custom_text": "Short 2" },
                { "question_id": "q3", "selected_option_ids": [], "custom_text": "Short 3" }
            ]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "retry_resp={retry_resp}");
    assert_eq!(retry_resp["status"], "answered");
}

#[tokio::test]
async fn non_terminal_inbox_ask_question_keeps_linked_agent_question_pending() {
    let h = setup_comms_harness().await;

    let (st, opened) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "title": "Follow-Up Preservation Room",
            "participant_agent_ids": [h.ic_a1_id],
            "initial_message": "Starting review."
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(opened["room"]["id"].as_str().unwrap()).unwrap();

    let room_tok = h
        .state
        .auth
        .issue_comms_turn_worker_token(
            h.org_id.clone(),
            h.ic_a1_id.clone(),
            room_id.clone(),
            RoomTurnId::new("rturn_followup_1").unwrap(),
            None,
            Some(600),
        )
        .await
        .unwrap();

    let (st, esc_resp) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{}/escalate", room_id.as_str()),
        room_tok.bearer_token.expose(),
        Some(json!({
            "reason": "Need owner choice on cache backend",
            "question": "Which cache tier?",
            "options": ["Memory", "Redis"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let card_id = esc_resp["escalation_card_id"].as_str().unwrap().to_string();

    // Non-terminal `ask_question` resolution keeps both the DecisionCard and linked agent_question pending.
    let (st, resolve_resp) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/inbox/{card_id}/resolve"),
        &h.owner_bearer,
        Some(json!({
            "action": "ask_question",
            "note": "What is the expected working set size?"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "resolve_resp={resolve_resp}");
    assert_eq!(resolve_resp["card"]["status"], "pending");

    let (st, room_detail) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{}", room_id.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(room_detail["room"]["status"], "needs_owner_input");
    assert_eq!(room_detail["room"]["pending_question_count"], 1);
    assert_eq!(room_detail["questions"][0]["status"], "pending");
}

#[tokio::test]
async fn inline_escalation_answer_records_exact_selected_option_or_none_for_custom_text() {
    let h = setup_comms_harness().await;

    let (st, opened) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "title": "Exact Option Recording Room",
            "participant_agent_ids": [h.ic_a1_id],
            "initial_message": "Evaluating options."
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(opened["room"]["id"].as_str().unwrap()).unwrap();

    let room_tok = h
        .state
        .auth
        .issue_comms_turn_worker_token(
            h.org_id.clone(),
            h.ic_a1_id.clone(),
            room_id.clone(),
            RoomTurnId::new("rturn_opt_record").unwrap(),
            None,
            Some(600),
        )
        .await
        .unwrap();

    // Part A: Selecting option 2 must record option 2 (not option 1) on the linked DecisionCard.
    let (st, esc1) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{}/escalate", room_id.as_str()),
        room_tok.bearer_token.expose(),
        Some(json!({
            "reason": "Choose serialization format",
            "question": "JSON or MessagePack?",
            "options": ["JSON", "MessagePack"],
            "recommended_option": "JSON"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let card1_id = esc1["escalation_card_id"].as_str().unwrap().to_string();

    let (st, room1) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{}", room_id.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let qid1 = room1["questions"][0]["id"].as_str().unwrap().to_string();

    let (st, ans1) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/questions/{qid1}/answer"),
        &h.owner_bearer,
        Some(json!({
            "answers": [{ "question_id": "q1", "selected_option_ids": ["opt2"] }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "ans1={ans1}");
    let _ = wait_until_turns_settled(&h, &room_id).await;

    let (st, resolved_inbox1) = json_request(
        &h.app,
        Method::GET,
        "/api/v1/inbox?status=resolved",
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let card1 = resolved_inbox1["cards"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"] == card1_id)
        .expect("card1 should be resolved");
    assert_eq!(
        card1["resolution"]["selected_option"], "MessagePack",
        "card1={card1}"
    );

    // Part B: Custom-text-only answer must record `selected_option: null` (never option 1).
    let (st, esc2) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{}/escalate", room_id.as_str()),
        room_tok.bearer_token.expose(),
        Some(json!({
            "reason": "Choose retry window",
            "question": "Which backoff window?",
            "options": ["5 seconds", "30 seconds"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let card2_id = esc2["escalation_card_id"].as_str().unwrap().to_string();

    let (st, room2) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{}", room_id.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let qid2 = room2["questions"]
        .as_array()
        .unwrap()
        .iter()
        .find(|q| q["status"] == "pending")
        .unwrap()["id"]
        .as_str()
        .unwrap()
        .to_string();

    let (st, ans2) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/questions/{qid2}/answer"),
        &h.owner_bearer,
        Some(json!({
            "answers": [{
                "question_id": "q1",
                "selected_option_ids": [],
                "custom_text": "Use 15 seconds with jitter"
            }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "ans2={ans2}");
    let _ = wait_until_turns_settled(&h, &room_id).await;

    let (st, resolved_inbox2) = json_request(
        &h.app,
        Method::GET,
        "/api/v1/inbox?status=resolved",
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let card2 = resolved_inbox2["cards"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"] == card2_id)
        .expect("card2 should be resolved");
    assert!(
        card2["resolution"]["selected_option"].is_null(),
        "custom-text-only answer must record selected_option: None; card2={card2}"
    );
    assert!(
        card2["resolution"]["note"]
            .as_str()
            .unwrap_or("")
            .contains("Use 15 seconds with jitter"),
        "card2={card2}"
    );
}

#[tokio::test]
async fn answering_stale_room_question_does_not_unblock_newer_blocking_escalation() {
    let h = setup_comms_harness().await;

    let (st, opened) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "title": "Stale Question Guard Room",
            "participant_agent_ids": [h.ic_a1_id],
            "initial_message": "Starting coordination."
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(opened["room"]["id"].as_str().unwrap()).unwrap();

    let room_tok = h
        .state
        .auth
        .issue_comms_turn_worker_token(
            h.org_id.clone(),
            h.ic_a1_id.clone(),
            room_id.clone(),
            RoomTurnId::new("rturn_stale_guard").unwrap(),
            None,
            Some(600),
        )
        .await
        .unwrap();

    // 1. Agent asks direct room question A -> room enters `needs_owner_input` (no escalation card).
    let (st, ask_a) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/questions",
        room_tok.bearer_token.expose(),
        Some(json!({
            "title": "Older question A",
            "room_id": room_id,
            "questions": [{
                "prompt": "Keep old endpoint?",
                "options": [{ "label": "Keep" }, { "label": "Drop" }]
            }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let qid_a = ask_a["question_id"].as_str().unwrap().to_string();

    // 2. Owner resumes room via a normal owner message (question A remains pending).
    let (st, msg_resp) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{}/messages", room_id.as_str()),
        &h.owner_bearer,
        Some(json!({
            "content": "Continue investigating first.",
            "mentioned_agent_ids": []
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "msg_resp={msg_resp}");
    assert_eq!(msg_resp["room"]["status"], "active");

    // 3. Agent escalates B -> room becomes `needs_owner_input` blocked on escalation card B.
    let (st, esc_b) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{}/escalate", room_id.as_str()),
        room_tok.bearer_token.expose(),
        Some(json!({
            "reason": "Blocking migration decision B",
            "question": "Approve schema migration B?",
            "options": ["Approve", "Defer"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "esc_b={esc_b}");
    let card_b_id = esc_b["escalation_card_id"].as_str().unwrap().to_string();

    // 4. Owner answers stale question A -> must NOT unblock newer escalation B!
    let (st, ans_a) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/questions/{qid_a}/answer"),
        &h.owner_bearer,
        Some(json!({
            "answers": [{ "question_id": "q1", "selected_option_ids": ["opt1"] }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "ans_a={ans_a}");
    assert_eq!(ans_a["status"], "answered");

    let (st, room_after) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{}", room_id.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        room_after["room"]["status"], "needs_owner_input",
        "answering stale question A must not resume room blocked on escalation B"
    );
    assert_eq!(room_after["room"]["escalation_card_id"], card_b_id);
    assert!(
        room_after["messages"]
            .as_array()
            .unwrap()
            .iter()
            .any(|m| m["sender_kind"] == "owner"
                && m["content"].as_str().unwrap_or("").contains("Keep")),
        "stale question A answer should still be recorded cleanly in room transcript"
    );
}

#[tokio::test]
async fn inbox_projection_resolves_product_and_project_for_older_pending_room_question_beyond_200_rooms()
 {
    use dispatch_core::{CommsRoomKind, CommsRoomStatus, ProjectId};
    use dispatch_server::owner::backend::{
        CommsParticipantRecord, CommsRoomRecord, NewCommsRoomInput,
    };

    let h = setup_comms_harness().await;
    let product_id = ProductId::new("prod_core").unwrap();

    let (st, created_proj) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/projects",
        &h.owner_bearer,
        Some(json!({
            "org_id": h.org_id,
            "product_id": product_id,
            "title": "Inbox Direct Lookup Project"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "created_proj={created_proj}");
    let project_id = ProjectId::new(created_proj["id"].as_str().unwrap()).unwrap();

    // Open a product + project scoped room and ask an unlinked direct room question.
    let (st, opened_old) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "title": "Older Scoped Room",
            "participant_agent_ids": [h.ic_a1_id],
            "initial_message": "Scoped room opening message.",
            "product_id": product_id,
            "project_id": project_id
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "opened_old={opened_old}");
    let old_room_id = RoomId::new(opened_old["room"]["id"].as_str().unwrap()).unwrap();

    let old_room_tok = h
        .state
        .auth
        .issue_comms_turn_worker_token(
            h.org_id.clone(),
            h.ic_a1_id.clone(),
            old_room_id.clone(),
            RoomTurnId::new("rturn_old_room").unwrap(),
            None,
            Some(600),
        )
        .await
        .unwrap();

    let (st, ask_old) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/questions",
        old_room_tok.bearer_token.expose(),
        Some(json!({
            "title": "Older scoped room question",
            "room_id": old_room_id,
            "questions": [{
                "prompt": "Ship v2 docs today?",
                "options": [{ "label": "Yes" }, { "label": "Next week" }]
            }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "ask_old={ask_old}");
    let qid_old = ask_old["question_id"].as_str().unwrap().to_string();

    // Seed 205 newer closed rooms directly in the backend so `old_room_id` falls outside any
    // 200-room recency slice.
    let base_ts = Utc::now() + ChronoDuration::seconds(10);
    for idx in 0..205 {
        let rid = RoomId::new(format!("room_filler_{idx:03}")).unwrap();
        let ts = base_ts + ChronoDuration::milliseconds(idx as i64);
        h.state
            .owner
            .backend()
            .create_comms_room(&NewCommsRoomInput {
                room: CommsRoomRecord {
                    id: rid.clone(),
                    org_id: h.org_id.clone(),
                    title: format!("Filler Room {idx}"),
                    topic: String::new(),
                    kind: CommsRoomKind::IntraTeam,
                    status: CommsRoomStatus::Closed,
                    pause_reason: None,
                    created_by_agent_id: Some(h.lead_a_id.clone()),
                    created_by_owner: false,
                    parent_chat_session_id: None,
                    product_id: None,
                    project_id: None,
                    ticket_id: None,
                    turn_count: 0,
                    turn_limit: DEFAULT_COMMS_ROOM_TURN_LIMIT,
                    escalation_card_id: None,
                    created_at: ts,
                    updated_at: ts,
                    closed_at: Some(ts),
                },
                participants: vec![CommsParticipantRecord {
                    room_id: rid,
                    agent_id: h.lead_a_id.clone(),
                    org_id: h.org_id.clone(),
                    invited_by_agent_id: None,
                    invited_by_owner: false,
                    joined_at: ts,
                }],
            })
            .await
            .unwrap();
    }

    // Filtered `/inbox` query by product_id + project_id must still find the older room question.
    let (st, inbox_filtered) = json_request(
        &h.app,
        Method::GET,
        &format!(
            "/api/v1/inbox?status=pending&product_id={}&project_id={}",
            product_id.as_str(),
            project_id.as_str()
        ),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "inbox_filtered={inbox_filtered}");
    let matched = inbox_filtered["cards"]
        .as_array()
        .unwrap()
        .iter()
        .find(|c| c["id"] == qid_old)
        .expect("older pending room question must resolve product_id/project_id via direct lookup");
    assert_eq!(matched["product_id"], product_id.as_str());
    assert_eq!(matched["project_id"], project_id.as_str());
}

#[tokio::test]
async fn duplicate_worker_ask_question_on_already_escalated_room_returns_conflict() {
    let h = setup_comms_harness().await;

    let (st, opened) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "title": "Duplicate Question Guard Room",
            "participant_agent_ids": [h.ic_a1_id],
            "initial_message": "Opening room."
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(opened["room"]["id"].as_str().unwrap()).unwrap();

    let room_tok = h
        .state
        .auth
        .issue_comms_turn_worker_token(
            h.org_id.clone(),
            h.ic_a1_id.clone(),
            room_id.clone(),
            RoomTurnId::new("rturn_dup_q_guard").unwrap(),
            None,
            Some(600),
        )
        .await
        .unwrap();

    // Concurrent calls on the same active room: exactly one wins (201) and the other gets 409.
    let body = json!({
        "title": "Confirm schema target",
        "room_id": room_id,
        "questions": [{
            "prompt": "Apply migration now?",
            "options": [{ "label": "Yes" }, { "label": "No" }]
        }]
    });
    let (r1, r2) = tokio::join!(
        json_request(
            &h.app,
            Method::POST,
            "/api/v1/worker/questions",
            room_tok.bearer_token.expose(),
            Some(body.clone()),
        ),
        json_request(
            &h.app,
            Method::POST,
            "/api/v1/worker/questions",
            room_tok.bearer_token.expose(),
            Some(body),
        ),
    );
    let mut statuses = [r1.0, r2.0];
    statuses.sort_by_key(|s| s.as_u16());
    assert_eq!(
        statuses,
        [StatusCode::CREATED, StatusCode::CONFLICT],
        "r1={r1:?}, r2={r2:?}"
    );

    let pending = h
        .state
        .owner
        .backend()
        .list_agent_questions_for_room(&h.org_id, &room_id)
        .await
        .unwrap();
    assert_eq!(
        pending.len(),
        1,
        "must not insert duplicate pending question"
    );
}

#[tokio::test]
async fn closing_room_dismisses_pending_questions_emits_closed_clears_attention_and_rejects_late_answer()
 {
    let h = setup_comms_harness().await;

    // --- Part A: Owner close on a chat-originated room with a pending question ---
    let (st, s_owner) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/chat/sessions",
        &h.owner_bearer,
        Some(json!({
            "org_id": h.org_id,
            "agent_id": h.lead_a_id,
            "scope_kind": "workspace",
            "title": "Owner Close Origin"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let owner_origin_sid = ChatSessionId::new(s_owner["session"]["id"].as_str().unwrap()).unwrap();

    let (st, opened_owner) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "title": "Owner Close Room",
            "participant_agent_ids": [h.ic_a1_id],
            "initial_message": "Checking with owner.",
            "parent_chat_session_id": owner_origin_sid
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let owner_room_id = RoomId::new(opened_owner["room"]["id"].as_str().unwrap()).unwrap();

    let tok_owner_room = h
        .state
        .auth
        .issue_comms_turn_worker_token(
            h.org_id.clone(),
            h.ic_a1_id.clone(),
            owner_room_id.clone(),
            RoomTurnId::new("rturn_owner_close_q").unwrap(),
            None,
            Some(600),
        )
        .await
        .unwrap();
    let (st, ask_owner) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/questions",
        tok_owner_room.bearer_token.expose(),
        Some(json!({
            "title": "Pending before owner close",
            "room_id": owner_room_id,
            "questions": [{ "prompt": "Proceed?", "options": [{ "label": "Yes" }] }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let qid_owner = ask_owner["question_id"].as_str().unwrap().to_string();

    // Owner closes the room.
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{}/close", owner_room_id.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // Pending question was dismissed, origin chat got CommsRoomClosed + cleared needs_attention,
    // and NO follow-up turn was enqueued on manual owner close.
    let q_after_owner = h
        .state
        .owner
        .backend()
        .get_agent_question(&h.org_id, &qid_owner)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        q_after_owner.status,
        dispatch_server::owner::types::AgentQuestionStatus::Dismissed
    );

    let (st, chat_owner_after) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/chat/sessions/{}", owner_origin_sid.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(chat_owner_after["session"]["pending_question_count"], 0);
    assert_eq!(chat_owner_after["session"]["needs_attention"], false);

    let (st, owner_events) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/chat/sessions/{}/events", owner_origin_sid.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        owner_events["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["event_type"] == "comms_room_closed"),
        "owner close must emit comms_room_closed to origin chat"
    );
    assert!(
        !owner_events["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| matches!(
                e["event_type"].as_str(),
                Some("question_requested" | "question_answered")
            )),
        "owner close must not emit question events onto origin chat: {owner_events}"
    );
    let (st, owner_turns) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/chat/sessions/{}/turns", owner_origin_sid.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(owner_turns["turns"].as_array().unwrap().len(), 0);

    // Late answer on closed room's question returns 409 Conflict.
    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/questions/{qid_owner}/answer"),
        &h.owner_bearer,
        Some(json!({ "answers": [{ "question_id": "q1", "selected_option_ids": ["opt1"] }] })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);

    // --- Part B: Worker close on a chat-originated room with a pending question + double-close ---
    let (st, s_worker) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/chat/sessions",
        &h.owner_bearer,
        Some(json!({
            "org_id": h.org_id,
            "agent_id": h.lead_a_id,
            "scope_kind": "workspace",
            "title": "Worker Close Origin"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let worker_origin_sid =
        ChatSessionId::new(s_worker["session"]["id"].as_str().unwrap()).unwrap();

    let (st, opened_worker) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "title": "Worker Close Room",
            "participant_agent_ids": [h.ic_a1_id],
            "initial_message": "Working.",
            "parent_chat_session_id": worker_origin_sid
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let worker_room_id = RoomId::new(opened_worker["room"]["id"].as_str().unwrap()).unwrap();

    let tok_worker_room = h
        .state
        .auth
        .issue_comms_turn_worker_token(
            h.org_id.clone(),
            h.ic_a1_id.clone(),
            worker_room_id.clone(),
            RoomTurnId::new("rturn_worker_close_q").unwrap(),
            None,
            Some(600),
        )
        .await
        .unwrap();
    let (st, ask_worker) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/questions",
        tok_worker_room.bearer_token.expose(),
        Some(json!({
            "title": "Pending before worker close",
            "room_id": worker_room_id,
            "questions": [{ "prompt": "Ship?", "options": [{ "label": "Yes" }] }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let qid_worker = ask_worker["question_id"].as_str().unwrap().to_string();

    // Double-close concurrently: both return 200 OK, but CommsRoomClosed + follow-up turn fire ONCE.
    let close_path = format!(
        "/api/v1/worker/comms/rooms/{}/close",
        worker_room_id.as_str()
    );
    let (c1, c2) = tokio::join!(
        json_request(
            &h.app,
            Method::POST,
            &close_path,
            &h.tokens[&h.ic_a1_id],
            Some(json!({})),
        ),
        json_request(
            &h.app,
            Method::POST,
            &close_path,
            &h.tokens[&h.ic_a1_id],
            Some(json!({})),
        ),
    );
    assert_eq!(c1.0, StatusCode::OK);
    assert_eq!(c2.0, StatusCode::OK);

    let q_after_worker = h
        .state
        .owner
        .backend()
        .get_agent_question(&h.org_id, &qid_worker)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        q_after_worker.status,
        dispatch_server::owner::types::AgentQuestionStatus::Dismissed
    );

    let (st, worker_events) = json_request(
        &h.app,
        Method::GET,
        &format!(
            "/api/v1/chat/sessions/{}/events",
            worker_origin_sid.as_str()
        ),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let closed_count = worker_events["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|e| e["event_type"] == "comms_room_closed")
        .count();
    assert_eq!(
        closed_count, 1,
        "double-close must emit comms_room_closed once"
    );
    assert!(
        !worker_events["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| matches!(
                e["event_type"].as_str(),
                Some("question_requested" | "question_answered")
            )),
        "worker close must not emit question events onto origin chat: {worker_events}"
    );

    let (st, worker_turns) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/chat/sessions/{}/turns", worker_origin_sid.as_str()),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(
        worker_turns["turns"].as_array().unwrap().len(),
        1,
        "double-close must enqueue follow-up turn once"
    );

    // Pre-validation guard: answering a still-pending question on an archived chat returns 409.
    let (st, s_arch) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/chat/sessions",
        &h.owner_bearer,
        Some(json!({
            "org_id": h.org_id,
            "agent_id": h.lead_a_id,
            "scope_kind": "workspace",
            "title": "Archived Chat Precheck"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let arch_sid = ChatSessionId::new(s_arch["session"]["id"].as_str().unwrap()).unwrap();
    let chat_tok = h
        .state
        .auth
        .issue_chat_turn_worker_token(
            h.org_id.clone(),
            h.lead_a_id.clone(),
            arch_sid.clone(),
            dispatch_core::ChatTurnId::new("cturn_arch_q").unwrap(),
            None,
            Some(600),
        )
        .await
        .unwrap();
    let (st, ask_arch) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/questions",
        chat_tok.bearer_token.expose(),
        Some(json!({
            "title": "Archived chat question",
            "chat_session_id": arch_sid,
            "questions": [{ "prompt": "Proceed?", "options": [{ "label": "Yes" }] }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let qid_arch = ask_arch["question_id"].as_str().unwrap().to_string();

    let (st, _) = json_request(
        &h.app,
        Method::PATCH,
        &format!("/api/v1/chat/sessions/{}", arch_sid.as_str()),
        &h.owner_bearer,
        Some(json!({ "status": "archived" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, _) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/questions/{qid_arch}/answer"),
        &h.owner_bearer,
        Some(json!({ "answers": [{ "question_id": "q1", "selected_option_ids": ["opt1"] }] })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT);
    assert_eq!(
        h.state
            .owner
            .backend()
            .get_agent_question(&h.org_id, &qid_arch)
            .await
            .unwrap()
            .unwrap()
            .status,
        dispatch_server::owner::types::AgentQuestionStatus::Pending
    );
}

#[tokio::test]
async fn require_no_escalation_card_under_room_lock_blocks_clearing_newer_card_b() {
    use dispatch_core::{CommsMessageSenderKind, RoomMessageId};
    use dispatch_server::owner::backend::{
        AppendCommsMessageInput, COMMS_ERR_ESCALATION_CARD_MISMATCH,
    };

    let h = setup_comms_harness().await;
    let (st, opened) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "title": "Atomic No-Card Guard Room",
            "participant_agent_ids": [h.ic_a1_id],
            "initial_message": "Coordinating."
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(opened["room"]["id"].as_str().unwrap()).unwrap();

    let room_tok = h
        .state
        .auth
        .issue_comms_turn_worker_token(
            h.org_id.clone(),
            h.ic_a1_id.clone(),
            room_id.clone(),
            RoomTurnId::new("rturn_nocard_guard").unwrap(),
            None,
            Some(600),
        )
        .await
        .unwrap();

    // Room escalates with Decision Card B.
    let (st, esc_b) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{}/escalate", room_id.as_str()),
        room_tok.bearer_token.expose(),
        Some(json!({
            "reason": "Blocking card B",
            "question": "Approve B?",
            "options": ["Approve", "Reject"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "esc_b={esc_b}");
    let card_b_id = esc_b["escalation_card_id"].as_str().unwrap().to_string();

    // Direct-question resume (`require_no_escalation_card: true`) MUST fail with Conflict under the
    // room lock and preserve escalation card B untouched.
    let err = h
        .state
        .owner
        .backend()
        .append_comms_message_and_enqueue_turns(
            &AppendCommsMessageInput {
                id: RoomMessageId::new("rmsg_stale_direct_q").unwrap(),
                org_id: h.org_id.clone(),
                room_id: room_id.clone(),
                sender_kind: CommsMessageSenderKind::Owner,
                sender_agent_id: None,
                turn_id: None,
                content: "Stale direct question answer".to_string(),
                mentioned_agent_ids: Vec::new(),
                model: None,
                tool_summary_json: None,
                resume_from_owner_input: true,
                expected_escalation_card_id: None,
                require_no_escalation_card: true,
                allow_non_active_for_close: false,
                delivery_events: Vec::new(),
            },
            &[],
        )
        .await
        .expect_err("require_no_escalation_card must reject room blocked by card B");
    assert!(matches!(
        err,
        dispatch_server::owner::OwnerError::Conflict(COMMS_ERR_ESCALATION_CARD_MISMATCH)
    ));

    let room_after = h
        .state
        .owner
        .backend()
        .get_comms_room(&h.org_id, &room_id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        room_after.status,
        dispatch_core::CommsRoomStatus::NeedsOwnerInput
    );
    assert_eq!(
        room_after.escalation_card_id.as_ref().map(|c| c.as_str()),
        Some(card_b_id.as_str())
    );
}

#[tokio::test]
async fn concurrent_inbox_resolve_prevents_double_delivery_from_question_answer() {
    use dispatch_core::DecisionCardId;
    use dispatch_server::owner::backend::ResolveDecisionCardInput;
    use dispatch_server::owner::types::InboxResolutionAction;

    let h = setup_comms_harness().await;
    let (st, opened) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "title": "Concurrent Inbox Race Room",
            "participant_agent_ids": [h.ic_a1_id],
            "initial_message": "Starting."
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(opened["room"]["id"].as_str().unwrap()).unwrap();

    let room_tok = h
        .state
        .auth
        .issue_comms_turn_worker_token(
            h.org_id.clone(),
            h.ic_a1_id.clone(),
            room_id.clone(),
            RoomTurnId::new("rturn_inbox_race").unwrap(),
            None,
            Some(600),
        )
        .await
        .unwrap();

    // Escalate to create paired DecisionCard + AgentQuestion.
    let (st, esc) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{}/escalate", room_id.as_str()),
        room_tok.bearer_token.expose(),
        Some(json!({
            "reason": "Need owner sign-off",
            "question": "Proceed with deploy?",
            "options": ["Proceed", "Hold"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "esc={esc}");
    let card_id = DecisionCardId::new(esc["escalation_card_id"].as_str().unwrap()).unwrap();
    let question = h
        .state
        .owner
        .backend()
        .find_agent_question_by_escalation_card(&h.org_id, &card_id)
        .await
        .unwrap()
        .expect("linked agent question must exist");

    // Simulate `/inbox/{card_id}/resolve` winning `resolve_decision_card_atomic` concurrently
    // right before `answer_agent_question` runs (prior to `sync_question_on_decision_card_resolved`).
    h.state
        .owner
        .backend()
        .resolve_decision_card_atomic(
            &h.org_id,
            &card_id,
            &ResolveDecisionCardInput {
                action: InboxResolutionAction::Accept,
                selected_option: None,
                note: Some("Resolved via inbox".to_string()),
                terminal_outcome: None,
                operator_id: "owner".to_string(),
            },
        )
        .await
        .unwrap();

    let msgs_before = h
        .state
        .owner
        .backend()
        .list_comms_messages(&h.org_id, &room_id)
        .await
        .unwrap()
        .len();

    // Answering the inline question settles the linked DecisionCard first, so it returns
    // `409 Conflict` immediately without settling/overwriting the question or double-delivering.
    let (st, ans) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/questions/{}/answer", question.id),
        &h.owner_bearer,
        Some(json!({
            "answers": [{ "question_id": "q1", "selected_option_ids": ["opt1"] }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "ans={ans}");

    let stored_q = h
        .state
        .owner
        .backend()
        .get_agent_question(&h.org_id, &question.id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        stored_q.status,
        dispatch_server::owner::types::AgentQuestionStatus::Pending,
        "question must not be settled or overwritten when linked card was already resolved"
    );

    let msgs_after = h
        .state
        .owner
        .backend()
        .list_comms_messages(&h.org_id, &room_id)
        .await
        .unwrap()
        .len();
    assert_eq!(
        msgs_after, msgs_before,
        "must not post duplicate room message when inbox resolution already won the card lock"
    );
}

#[tokio::test]
async fn answer_chat_question_with_paused_agent_returns_conflict_and_stays_pending() {
    let h = setup_comms_harness().await;
    let (st, created) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/chat/sessions",
        &h.owner_bearer,
        Some(json!({
            "org_id": h.org_id,
            "agent_id": h.lead_a_id,
            "scope_kind": "workspace",
            "title": "Paused Agent Question Session"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let sid = ChatSessionId::new(created["session"]["id"].as_str().unwrap()).unwrap();

    let chat_tok = h
        .state
        .auth
        .issue_chat_turn_worker_token(
            h.org_id.clone(),
            h.lead_a_id.clone(),
            sid.clone(),
            dispatch_core::ChatTurnId::new("cturn_paused_agent_q").unwrap(),
            None,
            Some(600),
        )
        .await
        .unwrap();
    let (st, ask) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/questions",
        chat_tok.bearer_token.expose(),
        Some(json!({
            "title": "Paused agent question",
            "chat_session_id": sid,
            "questions": [{ "prompt": "Continue?", "options": [{ "label": "Yes" }] }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let qid = ask["question_id"].as_str().unwrap().to_string();

    let (st, _) = json_request(
        &h.app,
        Method::PATCH,
        &format!("/api/v1/agents/{}", h.lead_a_id),
        &h.owner_bearer,
        Some(json!({ "availability": "paused" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, resp) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/questions/{qid}/answer"),
        &h.owner_bearer,
        Some(json!({
            "answers": [{ "question_id": "q1", "selected_option_ids": ["opt1"] }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "resp={resp}");
    assert_eq!(
        h.state
            .owner
            .backend()
            .get_agent_question(&h.org_id, &qid)
            .await
            .unwrap()
            .unwrap()
            .status,
        dispatch_server::owner::types::AgentQuestionStatus::Pending
    );
}

#[tokio::test]
async fn closing_escalated_room_resolves_linked_escalation_card() {
    use dispatch_core::DecisionCardId;

    let h = setup_comms_harness().await;
    let (st, opened) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "title": "Close Escalated Room Test",
            "participant_agent_ids": [h.ic_a1_id],
            "initial_message": "Starting."
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(opened["room"]["id"].as_str().unwrap()).unwrap();

    let room_tok = h
        .state
        .auth
        .issue_comms_turn_worker_token(
            h.org_id.clone(),
            h.ic_a1_id.clone(),
            room_id.clone(),
            RoomTurnId::new("rturn_close_esc").unwrap(),
            None,
            Some(600),
        )
        .await
        .unwrap();

    let (st, esc) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{}/escalate", room_id.as_str()),
        room_tok.bearer_token.expose(),
        Some(json!({
            "reason": "Need owner sign-off",
            "question": "Proceed?",
            "options": ["Yes", "No"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "esc={esc}");
    let card_id = DecisionCardId::new(esc["escalation_card_id"].as_str().unwrap()).unwrap();

    let (st, closed) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{}/close", room_id.as_str()),
        &h.owner_bearer,
        Some(json!({})),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "closed={closed}");
    assert!(closed["room"]["escalation_card_id"].is_null());

    let card_rec = h
        .state
        .owner
        .backend()
        .get_decision_card_record(&h.org_id, &card_id)
        .await
        .unwrap()
        .unwrap();
    assert!(!card_rec.card.is_pending());

    let (st, inbox) =
        json_request(&h.app, Method::GET, "/api/v1/inbox", &h.owner_bearer, None).await;
    assert_eq!(st, StatusCode::OK);
    let pending_cards = inbox["cards"]
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["status"] == "pending")
        .count();
    assert_eq!(pending_cards, 0, "inbox={inbox}");
}

#[tokio::test]
async fn clear_chat_session_attention_if_idle_preserves_unread_turn_failed() {
    use dispatch_server::owner::backend::AppendChatEventInput;

    let h = setup_comms_harness().await;
    let (st, created) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/chat/sessions",
        &h.owner_bearer,
        Some(json!({
            "org_id": h.org_id,
            "agent_id": h.lead_a_id,
            "scope_kind": "workspace",
            "title": "Unread Turn Failed Attention Test"
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let sid = ChatSessionId::new(created["session"]["id"].as_str().unwrap()).unwrap();
    let backend = h.state.owner.backend();

    let failed_ev = backend
        .append_chat_event(&AppendChatEventInput {
            org_id: h.org_id.clone(),
            session_id: sid.clone(),
            turn_id: None,
            event_type: "turn_failed".to_string(),
            payload_json: json!({ "error": "boom" }),
            mark_needs_attention: true,
        })
        .await
        .unwrap();

    let answered_ev = backend
        .append_chat_event(&AppendChatEventInput {
            org_id: h.org_id.clone(),
            session_id: sid.clone(),
            turn_id: None,
            event_type: "question_answered".to_string(),
            payload_json: json!({ "question_id": "q_test", "status": "answered" }),
            mark_needs_attention: false,
        })
        .await
        .unwrap();

    let after_idle = backend
        .clear_chat_session_attention_if_idle(&h.org_id, &sid, answered_ev.seq)
        .await
        .unwrap()
        .unwrap();
    assert!(
        after_idle.needs_attention,
        "unread turn_failed (seq {} > last_read_seq {}) must keep needs_attention = true",
        failed_ev.seq, after_idle.last_read_seq
    );

    // Once the owner reads past `turn_failed`, clearing attention when idle succeeds.
    backend
        .mark_chat_session_read(&h.org_id, &sid, Some(answered_ev.seq))
        .await
        .unwrap();
    let after_read = backend
        .clear_chat_session_attention_if_idle(&h.org_id, &sid, answered_ev.seq)
        .await
        .unwrap()
        .unwrap();
    assert!(!after_read.needs_attention);
}

#[tokio::test]
async fn create_agent_question_rejects_already_resolved_escalation_card() {
    use dispatch_core::{DecisionCard, DecisionCardId, DecisionCardKind, ProductId};
    use dispatch_server::owner::OwnerError;
    use dispatch_server::owner::backend::{CreateAgentQuestionRecord, ResolveDecisionCardInput};
    use dispatch_server::owner::types::{
        AgentQuestionOption, AgentQuestionPrompt, AgentQuestionSourceKind, InboxResolutionAction,
    };

    let h = setup_comms_harness().await;
    let backend = h.state.owner.backend();

    let (st, opened) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/worker/comms/rooms",
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "title": "Resolved Card Guard Room",
            "participant_agent_ids": [h.ic_a1_id],
            "initial_message": "Starting."
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED);
    let room_id = RoomId::new(opened["room"]["id"].as_str().unwrap()).unwrap();

    // Seed a pending clarification card with NO linked agent_questions row, then resolve it.
    let card_id = DecisionCardId::new("card_already_resolved_guard").unwrap();
    let card = DecisionCard::new(
        card_id.clone(),
        h.org_id.clone(),
        ProductId::new("prod_core").unwrap(),
        "Need owner direction",
        DecisionCardKind::ClarificationQuestion {
            question: "Which option?".to_string(),
            options: vec!["A".to_string(), "B".to_string()],
        },
    )
    .unwrap();
    backend
        .create_decision_card_with_metadata(&card, &json!({ "comms_room_id": room_id.as_str() }))
        .await
        .unwrap();
    backend
        .resolve_decision_card_atomic(
            &h.org_id,
            &card_id,
            &ResolveDecisionCardInput {
                action: InboxResolutionAction::Accept,
                selected_option: None,
                note: Some("Resolved before backfill".to_string()),
                terminal_outcome: None,
                operator_id: "owner".to_string(),
            },
        )
        .await
        .unwrap();

    // Attempting to insert a pending question pointing at the already-resolved card MUST fail
    // with Conflict (409) and leave no pending question persisted.
    let err = backend
        .create_agent_question(CreateAgentQuestionRecord {
            id: "q_resolved_card_guard".to_string(),
            org_id: h.org_id.clone(),
            source_kind: AgentQuestionSourceKind::Comms,
            chat_session_id: None,
            comms_room_id: Some(room_id),
            comms_room_title: Some("Resolved Card Guard Room".to_string()),
            turn_id: None,
            escalation_card_id: Some(card_id.clone()),
            asked_by_agent_id: h.ic_a1_id.clone(),
            asked_by_agent_name: "IC A1".to_string(),
            title: "Need owner direction".to_string(),
            context: None,
            questions: vec![AgentQuestionPrompt {
                id: "q1".to_string(),
                header: None,
                prompt: "Which option?".to_string(),
                multi_select: false,
                allow_custom: true,
                options: vec![AgentQuestionOption {
                    id: "opt1".to_string(),
                    label: "A".to_string(),
                    description: None,
                    recommended: false,
                }],
            }],
        })
        .await
        .expect_err("resolved escalation card must reject pending question creation");
    assert!(matches!(
        err,
        OwnerError::Conflict("linked escalation decision card is already resolved")
    ));
    assert!(
        backend
            .find_agent_question_by_escalation_card(&h.org_id, &card_id)
            .await
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn answer_card_backed_question_returns_error_when_room_delivery_fails() {
    use dispatch_core::{
        CommsRoomKind, CommsRoomStatus, DecisionCardId, MAX_COMMS_ROOM_TURN_LIMIT,
    };
    use dispatch_server::owner::backend::{
        CommsParticipantRecord, CommsRoomRecord, NewCommsRoomInput,
    };

    let h = setup_comms_harness().await;
    let backend = h.state.owner.backend();
    let now = Utc::now();

    // Seed a room already at MAX_COMMS_ROOM_TURN_LIMIT so resuming from paused fails delivery.
    let room_id = RoomId::new("room_card_delivery_fail").unwrap();
    backend
        .create_comms_room(&NewCommsRoomInput {
            room: CommsRoomRecord {
                id: room_id.clone(),
                org_id: h.org_id.clone(),
                title: "Card Delivery Failure Room".to_string(),
                topic: "Verify delivery failure never returns 200 OK".to_string(),
                kind: CommsRoomKind::IntraTeam,
                status: CommsRoomStatus::Active,
                pause_reason: None,
                created_by_agent_id: None,
                created_by_owner: true,
                parent_chat_session_id: None,
                product_id: None,
                project_id: None,
                ticket_id: None,
                turn_count: MAX_COMMS_ROOM_TURN_LIMIT,
                turn_limit: MAX_COMMS_ROOM_TURN_LIMIT,
                escalation_card_id: None,
                created_at: now,
                updated_at: now,
                closed_at: None,
            },
            participants: vec![
                CommsParticipantRecord {
                    room_id: room_id.clone(),
                    agent_id: h.lead_a_id.clone(),
                    org_id: h.org_id.clone(),
                    invited_by_agent_id: None,
                    invited_by_owner: true,
                    joined_at: now,
                },
                CommsParticipantRecord {
                    room_id: room_id.clone(),
                    agent_id: h.ic_a1_id.clone(),
                    org_id: h.org_id.clone(),
                    invited_by_agent_id: None,
                    invited_by_owner: true,
                    joined_at: now,
                },
            ],
        })
        .await
        .expect("seed max-limit room");

    // Escalate to create a paired DecisionCard + AgentQuestion, then pause (keeping card_id).
    let (st, esc) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/worker/comms/rooms/{room_id}/escalate"),
        &h.tokens[&h.lead_a_id],
        Some(json!({
            "reason": "Escalated at max turn limit",
            "question": "Approve wrap-up?",
            "options": ["Approve", "Hold"]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "esc={esc}");
    let card_id = DecisionCardId::new(esc["escalation_card_id"].as_str().unwrap()).unwrap();
    let question = backend
        .find_agent_question_by_escalation_card(&h.org_id, &card_id)
        .await
        .unwrap()
        .expect("linked agent question must exist");

    let (st, paused) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_id}/pause"),
        &h.owner_bearer,
        Some(json!({ "reason": "Turn limit reached" })),
    )
    .await;
    assert_eq!(st, StatusCode::OK, "paused={paused}");

    // Answering the card-backed question fails BEFORE committing under the room lock when
    // MAX_COMMS_ROOM_TURN_LIMIT is reached: returns 409 Conflict AND keeps BOTH the question
    // and the linked decision card cleanly `pending` (not wedged).
    let (st, ans) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/questions/{}/answer", question.id),
        &h.owner_bearer,
        Some(json!({
            "answers": [{ "question_id": "q1", "selected_option_ids": ["opt1"] }]
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CONFLICT, "ans={ans}");

    let question_after = backend
        .get_agent_question(&h.org_id, &question.id)
        .await
        .unwrap()
        .expect("question must still exist");
    assert_eq!(
        question_after.status,
        dispatch_server::owner::types::AgentQuestionStatus::Pending,
        "card-backed question must remain pending when max turn limit prevents room resume"
    );
    assert!(
        question_after.answers.is_none(),
        "question answers must not be committed when room resume is rejected"
    );

    let card_after = backend
        .get_decision_card_record(&h.org_id, &card_id)
        .await
        .unwrap()
        .expect("decision card must still exist");
    assert!(
        card_after.card.is_pending(),
        "linked decision card must remain pending when room resume is rejected"
    );

    let events = backend
        .list_comms_events(&h.org_id, &room_id, 0)
        .await
        .unwrap();
    assert!(
        !events.iter().any(|ev| ev.event_type == "question_answered"),
        "failed delivery must not emit a false question_answered event: {events:?}"
    );
}

#[tokio::test]
async fn comms_room_pending_approval_count_handles_distinct_cards_interrupts_closed_rooms_and_dead_turns()
 {
    use dispatch_core::{CommsMessageSenderKind, CommsTurnStatus, RoomMessageId};
    use dispatch_server::owner::backend::{
        AppendCommsEventInput, AppendCommsMessageInput, CompleteCommsTurnInput,
        EnqueueCommsTurnInput,
    };

    let h = setup_comms_harness().await;
    let backend = h.state.owner.backend();

    // Create two rooms: one active room and one room we will close.
    let (st, r1_body) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        Some(json!({
            "title": "Badge Projection Active Room",
            "participant_agent_ids": [h.lead_a_id.as_str(), h.ic_a1_id.as_str()],
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "r1={r1_body}");
    let room_active = RoomId::new(r1_body["room"]["id"].as_str().unwrap()).unwrap();
    assert_eq!(r1_body["room"]["pending_approval_count"], 0);

    let (st, r2_body) = json_request(
        &h.app,
        Method::POST,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        Some(json!({
            "title": "Badge Projection Closed Room",
            "participant_agent_ids": [h.lead_a_id.as_str(), h.ic_a1_id.as_str()],
        })),
    )
    .await;
    assert_eq!(st, StatusCode::CREATED, "r2={r2_body}");
    let room_closed = RoomId::new(r2_body["room"]["id"].as_str().unwrap()).unwrap();

    // Seed an active running turn and a failed turn in `room_active`.
    let msg_id = RoomMessageId::new("rmsg_badge_seed_1").unwrap();
    backend
        .append_comms_message(&AppendCommsMessageInput {
            id: msg_id.clone(),
            org_id: h.org_id.clone(),
            room_id: room_active.clone(),
            sender_kind: CommsMessageSenderKind::Owner,
            sender_agent_id: None,
            turn_id: None,
            content: "Trigger turn".to_string(),
            mentioned_agent_ids: vec![h.ic_a1_id.clone()],
            model: None,
            tool_summary_json: None,
            resume_from_owner_input: false,
            expected_escalation_card_id: None,
            require_no_escalation_card: false,
            allow_non_active_for_close: false,
            delivery_events: Vec::new(),
        })
        .await
        .unwrap();

    let dead_turn_id = RoomTurnId::new("rturn_badge_failed").unwrap();
    let live_turn_id = RoomTurnId::new("rturn_badge_running").unwrap();
    backend
        .enqueue_comms_turns(&[
            EnqueueCommsTurnInput {
                id: dead_turn_id.clone(),
                org_id: h.org_id.clone(),
                room_id: room_active.clone(),
                target_agent_id: h.ic_a1_id.clone(),
                triggered_by_message_id: msg_id.clone(),
            },
            EnqueueCommsTurnInput {
                id: live_turn_id.clone(),
                org_id: h.org_id.clone(),
                room_id: room_active.clone(),
                target_agent_id: h.ic_a1_id.clone(),
                triggered_by_message_id: msg_id.clone(),
            },
        ])
        .await
        .unwrap();
    let _ = backend
        .claim_next_queued_comms_turn(&h.org_id, &room_active)
        .await
        .unwrap();
    backend
        .complete_comms_turn(&CompleteCommsTurnInput {
            org_id: h.org_id.clone(),
            room_id: room_active.clone(),
            turn_id: dead_turn_id.clone(),
            status: CommsTurnStatus::Failed,
            error_message: Some("simulated crash".to_string()),
        })
        .await
        .unwrap();
    let _ = backend
        .claim_next_queued_comms_turn(&h.org_id, &room_active)
        .await
        .unwrap();

    // 1. Unresolved approval on a FAILED turn must NOT count.
    backend
        .append_comms_event(&AppendCommsEventInput {
            org_id: h.org_id.clone(),
            room_id: room_active.clone(),
            turn_id: Some(dead_turn_id.clone()),
            event_type: "approval_requested".to_string(),
            payload_json: json!({ "decision_card_id": "card_dead_turn_1" }),
        })
        .await
        .unwrap();
    // Blank / missing decision_card_id must also be ignored.
    backend
        .append_comms_event(&AppendCommsEventInput {
            org_id: h.org_id.clone(),
            room_id: room_active.clone(),
            turn_id: Some(live_turn_id.clone()),
            event_type: "approval_requested".to_string(),
            payload_json: json!({ "decision_card_id": "   " }),
        })
        .await
        .unwrap();

    let (st, detail0) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{room_active}"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(detail0["room"]["pending_approval_count"], 0);

    // 2. Active turn requests two distinct cards (with a duplicate event for the first) -> count 2.
    for cid in ["card_live_1", "card_live_1", "card_live_2"] {
        backend
            .append_comms_event(&AppendCommsEventInput {
                org_id: h.org_id.clone(),
                room_id: room_active.clone(),
                turn_id: Some(live_turn_id.clone()),
                event_type: "approval_requested".to_string(),
                payload_json: json!({ "decision_card_id": cid }),
            })
            .await
            .unwrap();
    }
    let (st, list2) = json_request(
        &h.app,
        Method::GET,
        "/api/v1/comms/rooms",
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let r_active_summary = list2["rooms"]
        .as_array()
        .unwrap()
        .iter()
        .find(|r| r["id"] == room_active.as_str())
        .unwrap();
    assert_eq!(r_active_summary["pending_approval_count"], 2);

    // 3. Resolving card_live_1 (cancelled/interrupted) drops count to 1; resolving card_live_2 drops to 0.
    backend
        .append_comms_event(&AppendCommsEventInput {
            org_id: h.org_id.clone(),
            room_id: room_active.clone(),
            turn_id: Some(live_turn_id.clone()),
            event_type: "approval_resolved".to_string(),
            payload_json: json!({
                "decision_card_id": "card_live_1",
                "approved": false,
                "resolution": "cancelled"
            }),
        })
        .await
        .unwrap();
    let (st, detail1) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{room_active}"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(detail1["room"]["pending_approval_count"], 1);

    backend
        .append_comms_event(&AppendCommsEventInput {
            org_id: h.org_id.clone(),
            room_id: room_active.clone(),
            turn_id: Some(live_turn_id.clone()),
            event_type: "approval_resolved".to_string(),
            payload_json: json!({
                "decision_card_id": "card_live_2",
                "approved": true,
                "resolution": "approved"
            }),
        })
        .await
        .unwrap();
    let (st, detail_zero) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{room_active}"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(detail_zero["room"]["pending_approval_count"], 0);

    // 4. Closed room with unresolved turn-less approval_requested must ALWAYS project 0.
    backend
        .append_comms_event(&AppendCommsEventInput {
            org_id: h.org_id.clone(),
            room_id: room_closed.clone(),
            turn_id: None,
            event_type: "approval_requested".to_string(),
            payload_json: json!({ "decision_card_id": "card_closed_room_1" }),
        })
        .await
        .unwrap();
    let (st, before_close) = json_request(
        &h.app,
        Method::GET,
        &format!("/api/v1/comms/rooms/{room_closed}"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert_eq!(before_close["room"]["pending_approval_count"], 1);

    let (st, closed_resp) = json_request(
        &h.app,
        Method::POST,
        &format!("/api/v1/comms/rooms/{room_closed}/close"),
        &h.owner_bearer,
        None,
    )
    .await;
    assert_eq!(st, StatusCode::OK, "close={closed_resp}");
    assert_eq!(closed_resp["room"]["pending_approval_count"], 0);
}
