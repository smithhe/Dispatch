//! Deterministic offline mock-HTTP integration tests for native Linear `actor=app` OAuth agent
//! identities, attributed GraphQL mutations, `@mention`/`AgentSession` routing, and `<2s`
//! `AgentSession` acknowledgements.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::post;
use axum::{Form, Json, Router};
use chrono::{Duration as ChronoDuration, Utc};
use dispatch_core::{AgentId, OrgId};
use dispatch_server::linear_identities::{
    AgentActivityKind, AgentAvailability, AgentIdentityEligibility, AgentIdentityGraphqlService,
    AgentRoutingAction, AgentSessionAckOutcome, AgentSessionAckService,
    InMemoryAgentAvailabilityProvider, InMemoryLinearAgentTokenStore, InMemoryLinearIdentityStore,
    LinearAgentIdentity, LinearAgentToken, LinearAgentTokenStore, LinearEventRouter,
    LinearIdentitiesConfig, LinearIdentityError, LinearIdentityRegistry, LinearIdentityStore,
    LinearOAuthAppCredentials, LinearOAuthClient, OAuthSecret, RegisterLinearAgentIdentityRequest,
    ReqwestLinearAgentGraphqlClient,
};
use dispatch_server::linear_subscriptions::client::extract_subscription_events;
use dispatch_server::linear_subscriptions::{
    AgentSessionSchemaReport, EventSource, IntrospectedField, LinearAgentSessionEventSnapshot,
    LinearCommentEventSnapshot, LinearIssueEventSnapshot, NormalizedLinearEvent, ResourceKind,
    build_agent_subscription_probe_operations, default_agent_session_subscription_for_field,
    default_agent_session_subscriptions, default_linear_subscriptions,
};
use serde_json::{Value, json};
use tokio::net::TcpListener;

#[derive(Debug, Clone)]
struct RecordedRequest {
    auth_header: Option<String>,
    body: Value,
}

struct GraphqlGate {
    entered_tx: tokio::sync::oneshot::Sender<()>,
    release_rx: tokio::sync::oneshot::Receiver<Option<(StatusCode, String)>>,
}

#[derive(Default)]
struct MockLinearState {
    oauth_forms: Mutex<Vec<HashMap<String, String>>>,
    graphql_requests: Mutex<Vec<RecordedRequest>>,
    issue_assignee_id: Mutex<Option<String>>,
    issue_delegate_id: Mutex<Option<String>>,
    fail_next_oauth_with: Mutex<Option<(StatusCode, String)>>,
    fail_next_graphql_with: Mutex<Option<(StatusCode, String)>>,
    oauth_delay: Mutex<Option<Duration>>,
    oauth_gates: Mutex<VecDeque<GraphqlGate>>,
    oauth_custom_response: Mutex<Option<Value>>,
    graphql_delay: Mutex<Option<Duration>>,
    graphql_gates: Mutex<VecDeque<GraphqlGate>>,
    oauth_redirect_location: Mutex<Option<String>>,
    activity_counter: Mutex<u64>,
    comment_counter: Mutex<u64>,
}

impl MockLinearState {
    fn enqueue_graphql_gate(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<Option<(StatusCode, String)>>,
    ) {
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        self.graphql_gates.lock().unwrap().push_back(GraphqlGate {
            entered_tx,
            release_rx,
        });
        (entered_rx, release_tx)
    }

    fn enqueue_oauth_gate(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<Option<(StatusCode, String)>>,
    ) {
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        self.oauth_gates.lock().unwrap().push_back(GraphqlGate {
            entered_tx,
            release_rx,
        });
        (entered_rx, release_tx)
    }
}

async fn wait_until_token_access_equals(
    token_store: &InMemoryLinearAgentTokenStore,
    org: &OrgId,
    agent: &AgentId,
    expected_access: &str,
) {
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if let Ok(Some(tok)) = token_store.get_token(org, agent).await
                && tok.access_token.expose() == expected_access
            {
                break;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("expected token update did not commit in time");
}

async fn wait_until_waiter_registered(
    ack_svc: &AgentSessionAckService,
    org: &OrgId,
    session_id: &str,
    expected: usize,
) {
    tokio::time::timeout(Duration::from_secs(1), async {
        while ack_svc.in_flight_waiter_count(org, session_id) < expected {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("follower task did not enter WaitForLeader in time");
}

async fn spawn_mock_linear_server() -> (String, Arc<MockLinearState>) {
    let state = Arc::new(MockLinearState::default());
    let app = Router::new()
        .route("/oauth/token", post(handle_mock_oauth_token))
        .route("/graphql", post(handle_mock_graphql))
        .with_state(Arc::clone(&state));

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback mock server");
    let addr = listener.local_addr().expect("mock server addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    (format!("http://{addr}"), state)
}

async fn handle_mock_oauth_token(
    State(state): State<Arc<MockLinearState>>,
    Form(form): Form<HashMap<String, String>>,
) -> axum::response::Response {
    state.oauth_forms.lock().unwrap().push(form.clone());

    let gate = state.oauth_gates.lock().unwrap().pop_front();
    if let Some(gate) = gate {
        let _ = gate.entered_tx.send(());
        if let Ok(Some((status, err_body))) = gate.release_rx.await {
            return (status, err_body).into_response();
        }
    }

    let delay = state.oauth_delay.lock().unwrap().take();
    if let Some(delay) = delay {
        tokio::time::sleep(delay).await;
    }

    if let Some(location) = state.oauth_redirect_location.lock().unwrap().take() {
        return (
            StatusCode::FOUND,
            [(header::LOCATION, location)],
            "redirecting",
        )
            .into_response();
    }

    if let Some((status, body)) = state.fail_next_oauth_with.lock().unwrap().take() {
        return (status, body).into_response();
    }

    if let Some(custom) = state.oauth_custom_response.lock().unwrap().take() {
        return (StatusCode::OK, Json(custom)).into_response();
    }

    let grant_type = form.get("grant_type").map(String::as_str).unwrap_or("");
    let actor = form.get("actor").map(String::as_str).unwrap_or("");
    if actor != "app" {
        return (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "invalid_request", "error_description": "missing actor=app" })),
        )
            .into_response();
    }

    match grant_type {
        "authorization_code" => (
            StatusCode::OK,
            Json(json!({
                "access_token": "lin_oauth_authcode_token_01",
                "refresh_token": "lin_refresh_token_01",
                "token_type": "Bearer",
                "expires_in": 3600,
                "scope": "read,write,app:assignable,app:mentionable"
            })),
        )
            .into_response(),
        "refresh_token" => (
            StatusCode::OK,
            Json(json!({
                "access_token": "lin_oauth_refreshed_token_02",
                "token_type": "Bearer",
                "expires_in": 7200
            })),
        )
            .into_response(),
        "client_credentials" => (
            StatusCode::OK,
            Json(json!({
                "access_token": "lin_oauth_client_creds_token_03",
                "token_type": "Bearer",
                "expires_in": 1800,
                "scope": "read,write"
            })),
        )
            .into_response(),
        _ => (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "unsupported_grant_type" })),
        )
            .into_response(),
    }
}

async fn handle_mock_graphql(
    State(state): State<Arc<MockLinearState>>,
    headers: HeaderMap,
    Json(body): Json<Value>,
) -> axum::response::Response {
    let auth_header = headers
        .get(header::AUTHORIZATION)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    state
        .graphql_requests
        .lock()
        .unwrap()
        .push(RecordedRequest {
            auth_header: auth_header.clone(),
            body: body.clone(),
        });

    let gate = state.graphql_gates.lock().unwrap().pop_front();
    if let Some(gate) = gate {
        let _ = gate.entered_tx.send(());
        if let Ok(Some((status, err_body))) = gate.release_rx.await {
            return (status, err_body).into_response();
        }
    }

    let delay = state.graphql_delay.lock().unwrap().take();
    if let Some(delay) = delay {
        tokio::time::sleep(delay).await;
    }

    if let Some((status, err_body)) = state.fail_next_graphql_with.lock().unwrap().take() {
        return (status, err_body).into_response();
    }

    let query = body.get("query").and_then(Value::as_str).unwrap_or("");
    let variables = body.get("variables").cloned().unwrap_or(Value::Null);

    if query.contains("issueUpdate") {
        let input = variables.get("input").and_then(Value::as_object);
        let new_delegate = input
            .and_then(|m| m.get("delegateId"))
            .and_then(Value::as_str)
            .map(str::to_string);
        *state.issue_delegate_id.lock().unwrap() = new_delegate.clone();
        // If a caller illegally passed `assigneeId`, overwrite it so tests immediately catch violations.
        if let Some(map) = input
            && map.contains_key("assigneeId")
        {
            *state.issue_assignee_id.lock().unwrap() = map
                .get("assigneeId")
                .and_then(Value::as_str)
                .map(str::to_string);
        }
        let assignee = state.issue_assignee_id.lock().unwrap().clone();
        let issue_id = variables
            .get("id")
            .and_then(Value::as_str)
            .unwrap_or("lin-issue-1");
        return (
            StatusCode::OK,
            Json(json!({
                "data": {
                    "issueUpdate": {
                        "success": true,
                        "issue": {
                            "id": issue_id,
                            "updatedAt": Utc::now().to_rfc3339(),
                            "assignee": assignee.map(|id| json!({ "id": id })),
                            "delegate": new_delegate.map(|id| json!({ "id": id }))
                        }
                    }
                }
            })),
        )
            .into_response();
    }

    if query.contains("commentCreate") {
        let mut count = state.comment_counter.lock().unwrap();
        *count += 1;
        let comment_id = format!("lin-comment-{}", *count);
        let issue_id = variables
            .pointer("/input/issueId")
            .and_then(Value::as_str)
            .unwrap_or("lin-issue-1");
        let author_id = match auth_header.as_deref() {
            Some("Bearer lin_oauth_planner_token") => "lin-actor-planner",
            Some("Bearer lin_oauth_builder_token") => "lin-actor-builder",
            _ => "lin-actor-unknown",
        };
        return (
            StatusCode::OK,
            Json(json!({
                "data": {
                    "commentCreate": {
                        "success": true,
                        "comment": {
                            "id": comment_id,
                            "createdAt": Utc::now().to_rfc3339(),
                            "issue": { "id": issue_id },
                            "user": { "id": author_id }
                        }
                    }
                }
            })),
        )
            .into_response();
    }

    if query.contains("agentActivityCreate") {
        let mut count = state.activity_counter.lock().unwrap();
        *count += 1;
        let activity_id = format!("lin-activity-{}", *count);
        let ephemeral = variables
            .pointer("/input/ephemeral")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        return (
            StatusCode::OK,
            Json(json!({
                "data": {
                    "agentActivityCreate": {
                        "success": true,
                        "agentActivity": {
                            "id": activity_id,
                            "createdAt": Utc::now().to_rfc3339(),
                            "ephemeral": ephemeral
                        }
                    }
                }
            })),
        )
            .into_response();
    }

    (
        StatusCode::OK,
        Json(json!({
            "data": {
                "viewer": {
                    "id": "lin-actor-planner",
                    "name": "Planner Agent",
                    "displayName": "Planner",
                    "isMe": true,
                    "app": true
                }
            }
        })),
    )
        .into_response()
}

fn mock_config(base_url: &str) -> LinearIdentitiesConfig {
    LinearIdentitiesConfig {
        graphql_url: format!("{base_url}/graphql"),
        oauth_token_url: format!("{base_url}/oauth/token"),
        oauth_authorize_url: format!("{base_url}/oauth/authorize"),
        ..LinearIdentitiesConfig::default()
    }
}

#[tokio::test]
async fn registry_allows_addressable_org_agents_and_rejects_internal_reviewer_seats() {
    let store = Arc::new(InMemoryLinearIdentityStore::with_roster_enforcement());
    let org_a = OrgId::new("org_alpha").unwrap();
    let org_b = OrgId::new("org_beta").unwrap();
    let planner = AgentId::new("agent_planner").unwrap();
    let reviewer = AgentId::new("agent_internal_reviewer").unwrap();
    let unregistered = AgentId::new("agent_missing").unwrap();

    store.register_roster_agent(org_a.clone(), planner.clone());
    store.register_roster_agent(org_a.clone(), reviewer.clone());
    store.register_roster_agent(org_b.clone(), planner.clone());

    let registry = LinearIdentityRegistry::new(store.clone());

    // Internal reviewer seat MUST fail closed with `InternalReviewerSeatNotAllowed`.
    let reviewer_err = registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org_a.clone(),
            agent_id: reviewer.clone(),
            eligibility: AgentIdentityEligibility::internal_reviewer(),
            linear_app_id: "lin-app-rev".into(),
            linear_actor_id: "lin-actor-rev".into(),
            oauth_client_id: "client-rev".into(),
            mention_handle: "@Reviewer".into(),
            oauth_scopes: vec!["read".into()],
            enabled: true,
        })
        .await
        .expect_err("internal reviewer seat must be rejected");
    assert!(matches!(
        reviewer_err,
        LinearIdentityError::InternalReviewerSeatNotAllowed { agent_id } if agent_id == reviewer
    ));

    // Agent missing from roster is rejected before persisting.
    let missing_err = registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org_a.clone(),
            agent_id: unregistered.clone(),
            eligibility: AgentIdentityEligibility::addressable(),
            linear_app_id: "lin-app-miss".into(),
            linear_actor_id: "lin-actor-miss".into(),
            oauth_client_id: "client-miss".into(),
            mention_handle: "missing".into(),
            oauth_scopes: vec!["read".into()],
            enabled: true,
        })
        .await
        .expect_err("unknown roster agent must fail");
    assert!(matches!(
        missing_err,
        LinearIdentityError::AgentNotFound { .. }
    ));

    // Addressable org agent registers cleanly with normalized lowercase mention handle.
    let saved = registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org_a.clone(),
            agent_id: planner.clone(),
            eligibility: AgentIdentityEligibility::addressable(),
            linear_app_id: "lin-app-planner".into(),
            linear_actor_id: "lin-actor-planner".into(),
            oauth_client_id: "client-planner".into(),
            mention_handle: "@Planner-Bot".into(),
            oauth_scopes: vec!["write".into(), "read".into(), "read".into()],
            enabled: true,
        })
        .await
        .expect("addressable org agent must register");
    assert_eq!(saved.mention_handle, "planner-bot");
    assert_eq!(saved.oauth_scopes, vec!["read", "write"]);

    // Case-insensitive lookup works within org_a, isolated from org_b.
    assert!(
        registry
            .get_by_mention_handle(&org_a, "PLANNER-BOT")
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        registry
            .get_by_mention_handle(&org_b, "planner-bot")
            .await
            .unwrap()
            .is_none()
    );

    // Org B can independently register the same actor ID and mention handle (strict org scoping).
    registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org_b.clone(),
            agent_id: planner.clone(),
            eligibility: AgentIdentityEligibility::addressable(),
            linear_app_id: "lin-app-planner-b".into(),
            linear_actor_id: "lin-actor-planner".into(),
            oauth_client_id: "client-planner-b".into(),
            mention_handle: "planner-bot".into(),
            oauth_scopes: vec!["read".into()],
            enabled: true,
        })
        .await
        .expect("org_b is isolated from org_a");

    // Removing the roster agent cascades deletion of its Linear identity.
    store.remove_roster_agent(&org_a, &planner);
    assert!(
        registry
            .get_by_agent(&org_a, &planner)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        registry
            .get_by_agent(&org_b, &planner)
            .await
            .unwrap()
            .is_some()
    );
}

#[tokio::test]
async fn oauth_client_exchanges_refreshes_enforces_https_and_never_leaks_secrets() {
    let (base_url, state) = spawn_mock_linear_server().await;
    let cfg = mock_config(&base_url);
    let oauth_client = LinearOAuthClient::new(cfg).expect("valid loopback config");
    let token_store = InMemoryLinearAgentTokenStore::new();

    let org = OrgId::new("org_demo").unwrap();
    let agent = AgentId::new("agent_planner").unwrap();
    let creds = LinearOAuthAppCredentials {
        client_id: "client-planner".into(),
        client_secret: OAuthSecret::new_secret("super_secret_client_key_999"),
        redirect_uri: Some("https://dispatch.example.com/oauth/callback".into()),
    };
    token_store
        .put_app_credentials(&org, &agent, creds.clone())
        .await
        .unwrap();

    // 1. Authorization code exchange with `actor=app`.
    let token = oauth_client
        .exchange_authorization_code(
            &creds,
            "auth_code_secret_111",
            "https://dispatch.example.com/oauth/callback",
        )
        .await
        .expect("auth code exchange succeeds");
    assert_eq!(token.actor_mode, "app");
    assert_eq!(token.access_token.expose(), "lin_oauth_authcode_token_01");
    assert_eq!(
        token.refresh_token.as_ref().map(OAuthSecret::expose),
        Some("lin_refresh_token_01")
    );

    // 2. Near-expiry proactive refresh persists refreshed token and preserves unrotated refresh_token.
    let near_expiry_token = LinearAgentToken::new(
        token.access_token.clone(),
        token.refresh_token.clone(),
        vec!["read".into(), "write".into()],
        Some(Utc::now() + ChronoDuration::seconds(30)),
        Utc::now(),
    );
    token_store
        .put_token(&org, &agent, near_expiry_token)
        .await
        .unwrap();

    let refreshed = oauth_client
        .get_valid_access_token(&token_store, &org, &agent, Utc::now())
        .await
        .expect("near-expiry token must auto-refresh");
    assert_eq!(
        refreshed.access_token.expose(),
        "lin_oauth_refreshed_token_02"
    );
    assert_eq!(
        refreshed.refresh_token.as_ref().map(OAuthSecret::expose),
        Some("lin_refresh_token_01"),
        "unrotated refresh token must be preserved"
    );

    // 3. Client credentials exchange with `actor=app`.
    let cc_token = oauth_client
        .exchange_client_credentials(&creds, &["read".into(), "write".into()])
        .await
        .expect("client_credentials succeeds");
    assert_eq!(
        cc_token.access_token.expose(),
        "lin_oauth_client_creds_token_03"
    );

    // 4. Redirects are rejected fail-closed.
    *state.oauth_redirect_location.lock().unwrap() =
        Some("https://evil.example.invalid/steal".into());
    let redir_err = oauth_client
        .exchange_client_credentials(&creds, &["read".into()])
        .await
        .expect_err("redirect must be rejected");
    assert!(matches!(
        redir_err,
        LinearIdentityError::OAuthExchange {
            status: Some(302),
            ..
        }
    ));

    // 5. Error body echoing client_secret and code is scrubbed before returning.
    *state.fail_next_oauth_with.lock().unwrap() = Some((
        StatusCode::BAD_REQUEST,
        "rejected client_secret=super_secret_client_key_999 code=auth_code_secret_222 Bearer lin_oauth_leaked_999".into(),
    ));
    let err = oauth_client
        .exchange_authorization_code(
            &creds,
            "auth_code_secret_222",
            "https://dispatch.example.com/oauth/callback",
        )
        .await
        .expect_err("400 must fail");
    let err_str = err.to_string();
    assert!(!err_str.contains("super_secret_client_key_999"));
    assert!(!err_str.contains("auth_code_secret_222"));
    assert!(!err_str.contains("lin_oauth_leaked_999"));
    assert!(err_str.contains("[REDACTED]"));

    // 6. Non-loopback plaintext HTTP is rejected.
    let mut insecure_cfg = mock_config(&base_url);
    insecure_cfg.oauth_token_url = "http://api.linear.app/oauth/token".into();
    assert!(LinearOAuthClient::new(insecure_cfg).is_err());

    // 7. Debug output on credentials, token, and store never leaks secrets.
    let debug_dump = format!("{creds:?} {refreshed:?} {token_store:?}");
    assert!(!debug_dump.contains("super_secret_client_key_999"));
    assert!(!debug_dump.contains("lin_oauth_refreshed_token_02"));
    assert!(!debug_dump.contains("lin_refresh_token_01"));
}

#[tokio::test]
async fn comments_use_distinct_agent_tokens_and_delegate_leaves_human_assignee_untouched() {
    let (base_url, state) = spawn_mock_linear_server().await;
    *state.issue_assignee_id.lock().unwrap() = Some("lin-human-owner-42".into());

    let cfg = mock_config(&base_url);
    let identity_store = Arc::new(InMemoryLinearIdentityStore::new());
    let registry = LinearIdentityRegistry::new(identity_store);
    let token_store = Arc::new(InMemoryLinearAgentTokenStore::new());
    let oauth_client = Arc::new(LinearOAuthClient::new(cfg.clone()).unwrap());
    let graphql_client = Arc::new(ReqwestLinearAgentGraphqlClient::new(cfg).unwrap());

    let org = OrgId::new("org_demo").unwrap();
    let planner = AgentId::new("agent_planner").unwrap();
    let builder = AgentId::new("agent_builder").unwrap();
    let disabled_agent = AgentId::new("agent_disabled").unwrap();
    let unregistered = AgentId::new("agent_unregistered").unwrap();

    for (agent_id, actor_id, handle, enabled, token_val) in [
        (
            planner.clone(),
            "lin-actor-planner",
            "planner",
            true,
            Some("lin_oauth_planner_token"),
        ),
        (
            builder.clone(),
            "lin-actor-builder",
            "builder",
            true,
            Some("lin_oauth_builder_token"),
        ),
        (
            disabled_agent.clone(),
            "lin-actor-disabled",
            "disabled-bot",
            false,
            Some("lin_oauth_disabled_token"),
        ),
    ] {
        registry
            .register(RegisterLinearAgentIdentityRequest {
                org_id: org.clone(),
                agent_id: agent_id.clone(),
                eligibility: AgentIdentityEligibility::addressable(),
                linear_app_id: format!("app-{handle}"),
                linear_actor_id: actor_id.into(),
                oauth_client_id: format!("client-{handle}"),
                mention_handle: handle.into(),
                oauth_scopes: vec!["read".into(), "write".into()],
                enabled,
            })
            .await
            .unwrap();
        if let Some(tok) = token_val {
            token_store
                .put_token(
                    &org,
                    &agent_id,
                    LinearAgentToken::new(
                        OAuthSecret::new_bearer_token(tok),
                        None,
                        vec!["read".into(), "write".into()],
                        Some(Utc::now() + ChronoDuration::hours(1)),
                        Utc::now(),
                    ),
                )
                .await
                .unwrap();
        }
    }

    let svc = AgentIdentityGraphqlService::new(registry, token_store, oauth_client, graphql_client);

    // Planner and Builder post attributed comments using their own distinct Bearer tokens.
    let c1 = svc
        .post_attributed_comment(&org, &planner, "lin-issue-99", "Spec ready for review.")
        .await
        .expect("planner comment succeeds");
    assert_eq!(c1.author_id.as_deref(), Some("lin-actor-planner"));

    let c2 = svc
        .post_attributed_comment(&org, &builder, "lin-issue-99", "Implementation PR opened.")
        .await
        .expect("builder comment succeeds");
    assert_eq!(c2.author_id.as_deref(), Some("lin-actor-builder"));

    // Disabled and unregistered agents are rejected fail-closed.
    assert!(matches!(
        svc.post_attributed_comment(&org, &disabled_agent, "lin-issue-99", "blocked")
            .await,
        Err(LinearIdentityError::IdentityDisabled { .. })
    ));
    assert!(matches!(
        svc.post_attributed_comment(&org, &unregistered, "lin-issue-99", "blocked")
            .await,
        Err(LinearIdentityError::IdentityNotFound { .. })
    ));

    // `assign_agent_delegate` updates ONLY `delegateId` and leaves human `assigneeId` untouched.
    let updated = svc
        .assign_agent_delegate(&org, &planner, Some(&builder), "lin-issue-99")
        .await
        .expect("delegate update succeeds");
    assert_eq!(updated.delegate_id.as_deref(), Some("lin-actor-builder"));
    assert_eq!(updated.assignee_id.as_deref(), Some("lin-human-owner-42"));

    let recorded = state.graphql_requests.lock().unwrap();
    assert_eq!(recorded.len(), 3);
    assert_eq!(
        recorded[0].auth_header.as_deref(),
        Some("Bearer lin_oauth_planner_token")
    );
    assert_eq!(
        recorded[1].auth_header.as_deref(),
        Some("Bearer lin_oauth_builder_token")
    );
    assert_eq!(
        recorded[2].auth_header.as_deref(),
        Some("Bearer lin_oauth_planner_token")
    );
    let update_input = recorded[2]
        .body
        .pointer("/variables/input")
        .and_then(Value::as_object)
        .expect("issueUpdate variables.input object");
    assert_eq!(
        update_input.get("delegateId").and_then(Value::as_str),
        Some("lin-actor-builder")
    );
    assert!(
        !update_input.contains_key("assigneeId"),
        "assign_agent_delegate must NEVER include assigneeId in IssueUpdateInput"
    );
}

#[tokio::test]
async fn mention_and_agent_session_routing_preserves_human_assignee_vs_agent_delegate() {
    let identity_store = Arc::new(InMemoryLinearIdentityStore::new());
    let registry = LinearIdentityRegistry::new(identity_store);
    let org = OrgId::new("org_demo").unwrap();
    let planner = AgentId::new("agent_planner").unwrap();
    let builder = AgentId::new("agent_builder").unwrap();

    registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org.clone(),
            agent_id: planner.clone(),
            eligibility: AgentIdentityEligibility::addressable(),
            linear_app_id: "app-planner".into(),
            linear_actor_id: "lin-actor-planner".into(),
            oauth_client_id: "client-planner".into(),
            mention_handle: "planner".into(),
            oauth_scopes: vec!["read".into(), "write".into()],
            enabled: true,
        })
        .await
        .unwrap();
    registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org.clone(),
            agent_id: builder.clone(),
            eligibility: AgentIdentityEligibility::addressable(),
            linear_app_id: "app-builder".into(),
            linear_actor_id: "lin-actor-builder".into(),
            oauth_client_id: "client-builder".into(),
            mention_handle: "builder".into(),
            oauth_scopes: vec!["read".into(), "write".into()],
            enabled: true,
        })
        .await
        .unwrap();

    let router = LinearEventRouter::new(registry);
    let now = Utc::now();

    // 1. Comment event parsed directly from a GraphQL subscription frame.
    let comment_frame = json!({
        "data": {
            "commentCreated": {
                "id": "lin-comment-100",
                "createdAt": now.to_rfc3339(),
                "updatedAt": now.to_rfc3339(),
                "body": "Hey @Planner please hand off to @unknown-user or @internal-reviewer.\nEmail admin@example.com.\n```\n@builder\n```",
                "user": { "id": "lin-human-user-1" },
                "issue": {
                    "id": "lin-issue-55",
                    "assignee": { "id": "lin-human-owner-7" },
                    "delegate": { "id": "lin-actor-builder" }
                }
            }
        }
    });
    let comment_events = extract_subscription_events("sub-comments", &comment_frame, now);
    assert_eq!(comment_events.len(), 1);

    let comment_actions = router.route_event(&org, &comment_events[0]).await.unwrap();
    assert_eq!(comment_actions.len(), 1);
    assert_eq!(
        comment_actions[0],
        AgentRoutingAction::AgentMentioned {
            org_id: org.clone(),
            agent_id: planner.clone(),
            mention_handle: "planner".into(),
            source_resource: ResourceKind::Comment,
            source_entity_id: "lin-comment-100".into(),
            issue_id: Some("lin-issue-55".into()),
            author_id: Some("lin-human-user-1".into()),
            human_assignee_id: Some("lin-human-owner-7".into()),
            agent_delegate_id: Some("lin-actor-builder".into()),
        }
    );

    // Self-authored comment by planner mentioning `@planner` does NOT emit a self-loop route.
    let self_comment = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Comment,
            "lin-comment-self",
            now,
        ),
        resource: ResourceKind::Comment,
        action: "create".into(),
        entity_id: "lin-comment-self".into(),
        created_at: Some(now),
        updated_at: now,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: now,
        source: EventSource::Subscription,
        field_shape: vec!["body".into(), "id".into()],
        issue: None,
        comment: Some(LinearCommentEventSnapshot {
            issue_id: Some("lin-issue-55".into()),
            body: Some("Status update from @planner".into()),
            author_id: Some("lin-actor-planner".into()),
            issue_assignee_id: Some("lin-human-owner-7".into()),
            issue_delegate_id: Some("lin-actor-builder".into()),
        }),
        agent_session: None,
    };
    assert!(
        router
            .route_event(&org, &self_comment)
            .await
            .unwrap()
            .is_empty()
    );

    // 2. Issue event with distinct human assignee and agent delegate emits AgentDelegated (NOT from assignee).
    let issue_event = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-issue-55",
            now,
        ),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-issue-55".into(),
        created_at: Some(now),
        updated_at: now,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: now,
        source: EventSource::Subscription,
        field_shape: vec!["assignee".into(), "delegate".into(), "id".into()],
        issue: Some(LinearIssueEventSnapshot {
            assignee_id: Some("lin-human-owner-7".into()),
            has_assignee_field: true,
            delegate_id: Some("lin-actor-builder".into()),
            has_delegate_field: true,
            ..LinearIssueEventSnapshot::default()
        }),
        comment: None,
        agent_session: None,
    };
    let issue_actions = router.route_event(&org, &issue_event).await.unwrap();
    assert_eq!(
        issue_actions,
        vec![AgentRoutingAction::AgentDelegated {
            org_id: org.clone(),
            agent_id: builder.clone(),
            issue_id: "lin-issue-55".into(),
            linear_actor_id: "lin-actor-builder".into(),
            human_assignee_id: Some("lin-human-owner-7".into()),
            agent_delegate_id: Some("lin-actor-builder".into()),
        }]
    );

    // 3. AgentSession subscription frame routes AgentSessionReceived with preserved human assignee & delegate.
    let session_frame = json!({
        "data": {
            "agentSessionCreated": {
                "id": "lin-session-77",
                "createdAt": now.to_rfc3339(),
                "updatedAt": now.to_rfc3339(),
                "status": "pending",
                "appUser": { "id": "lin-actor-planner" },
                "prompt": "Please triage this issue and coordinate with @builder.",
                "issue": {
                    "id": "lin-issue-55",
                    "assignee": { "id": "lin-human-owner-7" },
                    "delegate": { "id": "lin-actor-builder" }
                }
            }
        }
    });
    let session_events = extract_subscription_events("sub-agent-session", &session_frame, now);
    assert_eq!(session_events.len(), 1);
    let session_actions = router.route_event(&org, &session_events[0]).await.unwrap();
    assert_eq!(session_actions.len(), 2);
    assert!(matches!(
        &session_actions[0],
        AgentRoutingAction::AgentSessionReceived {
            agent_id,
            session_id,
            human_assignee_id,
            agent_delegate_id,
            ..
        } if agent_id == &planner
            && session_id == "lin-session-77"
            && human_assignee_id.as_deref() == Some("lin-human-owner-7")
            && agent_delegate_id.as_deref() == Some("lin-actor-builder")
    ));
    assert!(matches!(
        &session_actions[1],
        AgentRoutingAction::AgentMentioned {
            agent_id,
            mention_handle,
            human_assignee_id,
            agent_delegate_id,
            ..
        } if agent_id == &builder
            && mention_handle == "builder"
            && human_assignee_id.as_deref() == Some("lin-human-owner-7")
            && agent_delegate_id.as_deref() == Some("lin-actor-builder")
    ));

    // 4. AgentSession explicitly addressed to an unregistered/internal actor is NOT misrouted
    //    to the issue's delegated agent.
    let foreign_session = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::AgentSession,
            "lin-session-foreign",
            now,
        ),
        resource: ResourceKind::AgentSession,
        action: "created".into(),
        entity_id: "lin-session-foreign".into(),
        created_at: Some(now),
        updated_at: now,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: now,
        source: EventSource::Subscription,
        field_shape: vec!["appUser".into(), "id".into()],
        issue: None,
        comment: None,
        agent_session: Some(LinearAgentSessionEventSnapshot {
            issue_id: Some("lin-issue-55".into()),
            app_user_id: Some("lin-actor-internal-reviewer".into()),
            actor_id: None,
            status: Some("pending".into()),
            prompt_body: Some("Foreign session mentioning @builder should not route".into()),
            assignee_id: Some("lin-human-owner-7".into()),
            delegate_id: Some("lin-actor-builder".into()),
        }),
    };
    assert!(
        router
            .route_event(&org, &foreign_session)
            .await
            .unwrap()
            .is_empty()
    );

    // 5. Delete/remove events and terminal AgentSession states emit zero routes.
    let mut deleted_comment = comment_events[0].clone();
    deleted_comment.action = "remove".into();
    assert!(
        router
            .route_event(&org, &deleted_comment)
            .await
            .unwrap()
            .is_empty()
    );

    let mut completed_session = session_events[0].clone();
    if let Some(ref mut snap) = completed_session.agent_session {
        snap.status = Some("complete".into());
    }
    assert!(
        router
            .route_event(&org, &completed_session)
            .await
            .unwrap()
            .is_empty()
    );

    // 6. Routine Issue updates with unchanged delegate/description do NOT re-fire AgentDelegated
    //    or AgentMentioned, while explicit delegation transitions DO emit AgentDelegated.
    assert!(
        router
            .route_event(&org, &issue_event)
            .await
            .unwrap()
            .is_empty(),
        "second update with unchanged delegate_id must not re-fire AgentDelegated"
    );

    let title_only_update = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-issue-updatedfrom",
            now,
        ),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-issue-updatedfrom".into(),
        created_at: Some(now),
        updated_at: now,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: now,
        source: EventSource::Subscription,
        field_shape: vec!["delegate".into(), "id".into(), "title".into()],
        issue: Some(LinearIssueEventSnapshot {
            assignee_id: Some("lin-human-owner-7".into()),
            has_assignee_field: true,
            delegate_id: Some("lin-actor-builder".into()),
            has_delegate_field: true,
            description: Some("Ping @planner".into()),
            has_description_field: true,
            has_updated_from: true,
            updated_from_delegate: false,
            updated_from_description: false,
            ..LinearIssueEventSnapshot::default()
        }),
        comment: None,
        agent_session: None,
    };
    assert!(
        router
            .route_event(&org, &title_only_update)
            .await
            .unwrap()
            .is_empty(),
        "updatedFrom without delegate/description changes must not re-dispatch agents"
    );

    let mut reassigned_issue = issue_event.clone();
    if let Some(ref mut snap) = reassigned_issue.issue {
        snap.delegate_id = Some("lin-actor-planner".into());
    }
    let reassigned_actions = router.route_event(&org, &reassigned_issue).await.unwrap();
    assert_eq!(reassigned_actions.len(), 1);
    assert!(matches!(
        &reassigned_actions[0],
        AgentRoutingAction::AgentDelegated { agent_id, .. } if agent_id == &planner
    ));
}

#[tokio::test]
async fn agent_session_ack_service_acks_all_availability_states_under_2s_and_deduplicates() {
    let (base_url, state) = spawn_mock_linear_server().await;
    let mut cfg = mock_config(&base_url);
    cfg.ack_http_timeout = Duration::from_millis(500);

    let identity_store = Arc::new(InMemoryLinearIdentityStore::new());
    let registry = LinearIdentityRegistry::new(identity_store);
    let token_store = Arc::new(InMemoryLinearAgentTokenStore::new());
    let oauth_client = Arc::new(LinearOAuthClient::new(cfg.clone()).unwrap());
    let graphql_client = Arc::new(ReqwestLinearAgentGraphqlClient::new(cfg.clone()).unwrap());
    let availability = Arc::new(InMemoryAgentAvailabilityProvider::new());

    let org = OrgId::new("org_demo").unwrap();
    let agent = AgentId::new("agent_planner").unwrap();

    registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org.clone(),
            agent_id: agent.clone(),
            eligibility: AgentIdentityEligibility::addressable(),
            linear_app_id: "app-planner".into(),
            linear_actor_id: "lin-actor-planner".into(),
            oauth_client_id: "client-planner".into(),
            mention_handle: "planner".into(),
            oauth_scopes: vec!["read".into(), "write".into()],
            enabled: true,
        })
        .await
        .unwrap();
    token_store
        .put_token(
            &org,
            &agent,
            LinearAgentToken::new(
                OAuthSecret::new_bearer_token("lin_oauth_planner_token"),
                None,
                vec!["read".into(), "write".into()],
                Some(Utc::now() + ChronoDuration::hours(1)),
                Utc::now(),
            ),
        )
        .await
        .unwrap();

    let ack_svc = AgentSessionAckService::new(
        cfg,
        registry,
        token_store,
        oauth_client,
        graphql_client,
        availability.clone(),
    )
    .expect("valid ack service");

    let make_session_event = |session_id: &str, action: &str, prompt: Option<&str>| {
        let now = Utc::now();
        NormalizedLinearEvent {
            dedupe_key: format!("agent_session:{session_id}:{action}:{}", now.to_rfc3339()),
            resource: ResourceKind::AgentSession,
            action: action.into(),
            entity_id: session_id.into(),
            created_at: Some(now),
            updated_at: now,
            has_server_timestamp: true,
            has_updated_at: true,
            observed_at: now,
            source: EventSource::Subscription,
            field_shape: vec!["createdAt".into(), "id".into(), "status".into()],
            issue: None,
            comment: None,
            agent_session: Some(LinearAgentSessionEventSnapshot {
                issue_id: Some("lin-issue-1".into()),
                app_user_id: Some("lin-actor-planner".into()),
                actor_id: None,
                status: Some("pending".into()),
                prompt_body: prompt.map(str::to_string),
                assignee_id: Some("lin-human-1".into()),
                delegate_id: Some("lin-actor-planner".into()),
            }),
        }
    };

    // 1. Verify immediate <2s ack across all 4 availability states.
    let scenarios = [
        (
            "sess-avail",
            "created",
            None,
            AgentAvailability::Available,
            AgentActivityKind::Thought,
            "starting work",
        ),
        (
            "sess-busy",
            "prompted",
            Some("Can you also check tests?"),
            AgentAvailability::Busy {
                active_ticket_id: "TCK-101".into(),
                queue_depth: 1,
            },
            AgentActivityKind::Thought,
            "TCK-101",
        ),
        (
            "sess-paused",
            "updated",
            Some("New follow-up prompt"),
            AgentAvailability::Paused {
                reason: Some("budget checkpoint".into()),
            },
            AgentActivityKind::Thought,
            "paused",
        ),
        (
            "sess-offline",
            "created",
            None,
            AgentAvailability::Offline,
            AgentActivityKind::Thought,
            "offline",
        ),
    ];

    for (session_id, action, prompt, avail, expected_kind, expected_snippet) in scenarios {
        availability.set_availability(org.clone(), agent.clone(), avail.clone());
        let event = make_session_event(session_id, action, prompt);
        let outcome = ack_svc
            .handle_event(&org, &event)
            .await
            .expect("ack must succeed");
        let AgentSessionAckOutcome::Acked(receipt) = outcome else {
            panic!("expected Acked outcome for {session_id}, got {outcome:?}");
        };
        assert_eq!(receipt.session_id, session_id);
        assert_eq!(receipt.agent_id, agent);
        assert_eq!(receipt.availability, avail);
        assert_eq!(receipt.activity_kind, expected_kind);
        assert!(receipt.ack_body.contains(expected_snippet));
        assert!(receipt.within_sla_2000ms);
        assert!(receipt.ack_latency_ms < 2_000);
        assert!(receipt.has_authoritative_timestamp);

        // Idempotent replay of the exact same `(session_id, event_dedupe_key)` is suppressed.
        let replay = ack_svc.handle_event(&org, &event).await.unwrap();
        assert!(matches!(
            replay,
            AgentSessionAckOutcome::DuplicateSuppressed { .. }
        ));
    }
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 4);

    // 2. Subsequent `updated` event with a newer `updatedAt` (different dedupe_key) carrying the
    //    exact same persisted prompt as `sess-paused` MUST be suppressed (no self-ack loop).
    let mut unchanged_prompt_update =
        make_session_event("sess-paused", "updated", Some("New follow-up prompt"));
    unchanged_prompt_update.dedupe_key = "agent_session:sess-paused:updated:later-ts".into();
    assert!(matches!(
        ack_svc
            .handle_event(&org, &unchanged_prompt_update)
            .await
            .unwrap(),
        AgentSessionAckOutcome::DuplicateSuppressed { .. }
    ));

    // A genuinely new prompt on `sess-paused` IS acked.
    let mut fresh_prompt_update =
        make_session_event("sess-paused", "updated", Some("Second distinct follow-up"));
    fresh_prompt_update.dedupe_key = "agent_session:sess-paused:updated:fresh-prompt".into();
    assert!(matches!(
        ack_svc
            .handle_event(&org, &fresh_prompt_update)
            .await
            .unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));

    // 3. Catch-up replays, terminal session states, and promptless `updated` events are ignored.
    let mut catchup_event = make_session_event("sess-catchup", "created", None);
    catchup_event.source = EventSource::CatchUpQuery;
    assert!(matches!(
        ack_svc.handle_event(&org, &catchup_event).await.unwrap(),
        AgentSessionAckOutcome::Ignored { .. }
    ));

    let mut terminal_event = make_session_event("sess-done", "updated", Some("Persisted prompt"));
    if let Some(ref mut snap) = terminal_event.agent_session {
        snap.status = Some("complete".into());
    }
    assert!(matches!(
        ack_svc.handle_event(&org, &terminal_event).await.unwrap(),
        AgentSessionAckOutcome::Ignored { .. }
    ));

    let no_prompt_update = make_session_event("sess-noprompt", "updated", None);
    assert!(matches!(
        ack_svc.handle_event(&org, &no_prompt_update).await.unwrap(),
        AgentSessionAckOutcome::Ignored { .. }
    ));

    // 4. Concurrent duplicate delivery coalesces on leader outcome: when leader fails, follower
    //    takes over and succeeds instead of being silently dropped.
    let (leader_entered, leader_release) = state.enqueue_graphql_gate();
    let concurrent_event = make_session_event("sess-concurrent-retry", "created", None);
    let svc_a = ack_svc.clone();
    let svc_b = ack_svc.clone();
    let org_a = org.clone();
    let org_b = org.clone();
    let evt_a = concurrent_event.clone();
    let evt_b = concurrent_event.clone();
    let task_a = tokio::spawn(async move { svc_a.handle_event(&org_a, &evt_a).await });
    leader_entered.await.unwrap();
    let task_b = tokio::spawn(async move { svc_b.handle_event(&org_b, &evt_b).await });
    wait_until_waiter_registered(&ack_svc, &org, "sess-concurrent-retry", 1).await;
    leader_release
        .send(Some((
            StatusCode::INTERNAL_SERVER_ERROR,
            "transient 500".into(),
        )))
        .unwrap();
    let res_a = task_a.await.unwrap();
    let res_b = task_b.await.unwrap();
    assert!(res_a.is_err(), "leader should see the transient 500");
    assert!(
        matches!(res_b.unwrap(), AgentSessionAckOutcome::Acked(_)),
        "concurrent follower must retry and succeed after leader fails"
    );

    // 5. Slow endpoint exceeding `ack_http_timeout` deterministically returns `AckTimeout`.
    *state.graphql_delay.lock().unwrap() = Some(Duration::from_millis(750));
    let slow_event = make_session_event("sess-slow", "created", None);
    let err = ack_svc
        .handle_event(&org, &slow_event)
        .await
        .expect_err("slow ack must time out inside SLA budget");
    assert!(
        matches!(err, LinearIdentityError::AckTimeout { .. }),
        "expected deterministic AckTimeout, got {err:?}"
    );
}

#[tokio::test]
async fn subscription_queries_select_identity_fields_and_extract_envelope_prompts() {
    let core_ops = default_linear_subscriptions();
    let issue_created = core_ops
        .iter()
        .find(|op| op.id == "issue-created")
        .expect("issue-created op");
    assert!(issue_created.payload.query.contains("description"));
    assert!(issue_created.payload.query.contains("assignee { id }"));
    assert!(issue_created.payload.query.contains("delegate { id }"));

    let comment_created = core_ops
        .iter()
        .find(|op| op.id == "comment-created")
        .expect("comment-created op");
    assert!(comment_created.payload.query.contains("body"));
    assert!(comment_created.payload.query.contains("user { id }"));
    assert!(comment_created.payload.query.contains("assignee { id }"));
    assert!(comment_created.payload.query.contains("delegate { id }"));

    for op in default_agent_session_subscriptions()
        .into_iter()
        .filter(|op| op.id.starts_with("agent-session-"))
        .chain(default_agent_session_subscription_for_field(
            "agentSessionPrompted",
        ))
    {
        assert!(op.payload.query.contains("appUser { id }"));
        assert!(op.payload.query.contains("comment { body }"));
        assert!(op.payload.query.contains("assignee { id }"));
        assert!(op.payload.query.contains("delegate { id }"));
    }

    let schema = AgentSessionSchemaReport {
        viewer_is_app: Some(true),
        agent_subscription_fields: vec![IntrospectedField {
            name: "agentSessionCreated".into(),
            description: None,
            return_type: "AgentSession!".into(),
            arg_names: vec![],
        }],
        agent_query_fields: vec![],
        agent_mutation_fields: vec![],
        agent_session_type_fields: vec![
            "id".into(),
            "createdAt".into(),
            "updatedAt".into(),
            "status".into(),
            "promptContext".into(),
            "appUser".into(),
            "comment".into(),
            "issue".into(),
        ],
        agent_activity_type_fields: vec![],
        graphql_errors: vec![],
    };
    let probe_ops = build_agent_subscription_probe_operations(&schema);
    let q = &probe_ops[0].1.payload.query;
    assert!(q.contains("appUser { id }"));
    assert!(q.contains("promptContext"));
    assert!(q.contains("comment { body }"));
    assert!(q.contains("issue { id assignee { id } delegate { id } }"));

    // Envelope-wrapped AgentSession preserves envelope-level `promptContext` / `agentActivity`.
    let now = Utc::now();
    let envelope_frame = json!({
        "data": {
            "agentSessionEvent": {
                "action": "prompted",
                "type": "AgentSession",
                "promptContext": "Envelope prompt context @builder",
                "data": {
                    "id": "as-env-99",
                    "createdAt": now.to_rfc3339(),
                    "updatedAt": now.to_rfc3339(),
                    "status": "active",
                    "appUser": { "id": "lin-actor-planner" },
                    "issue": {
                        "id": "lin-issue-88",
                        "assignee": { "id": "lin-human-1" },
                        "delegate": { "id": "lin-actor-planner" }
                    }
                }
            }
        }
    });
    let events = extract_subscription_events("sub-env", &envelope_frame, now);
    assert_eq!(events.len(), 1);
    let snap = events[0]
        .agent_session
        .as_ref()
        .expect("agent_session snapshot");
    assert_eq!(snap.app_user_id.as_deref(), Some("lin-actor-planner"));
    assert_eq!(
        snap.prompt_body.as_deref(),
        Some("Envelope prompt context @builder")
    );
    assert_eq!(snap.assignee_id.as_deref(), Some("lin-human-1"));
    assert_eq!(snap.delegate_id.as_deref(), Some("lin-actor-planner"));
}

#[tokio::test]
async fn oauth_singleflight_leeway_fallback_expires_in_bounds_401_retry_and_cancel_safety() {
    let (base_url, state) = spawn_mock_linear_server().await;
    let mut cfg = mock_config(&base_url);
    cfg.ack_http_timeout = Duration::from_millis(120);

    let oauth_client = Arc::new(LinearOAuthClient::new(cfg.clone()).unwrap());
    let token_store = Arc::new(InMemoryLinearAgentTokenStore::new());
    let identity_store = Arc::new(InMemoryLinearIdentityStore::new());
    let registry = LinearIdentityRegistry::new(identity_store);
    let graphql_client = Arc::new(ReqwestLinearAgentGraphqlClient::new(cfg.clone()).unwrap());
    let availability = Arc::new(InMemoryAgentAvailabilityProvider::new());

    let org = OrgId::new("org_demo").unwrap();
    let agent = AgentId::new("agent_planner").unwrap();
    registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org.clone(),
            agent_id: agent.clone(),
            eligibility: AgentIdentityEligibility::addressable(),
            linear_app_id: "app-planner".into(),
            linear_actor_id: "lin-actor-planner".into(),
            oauth_client_id: "client-planner".into(),
            mention_handle: "planner".into(),
            oauth_scopes: vec!["read".into(), "write".into()],
            enabled: true,
        })
        .await
        .unwrap();

    let creds = LinearOAuthAppCredentials {
        client_id: "client-planner".into(),
        client_secret: OAuthSecret::new_secret("client_secret_sf_1"),
        redirect_uri: None,
    };
    token_store
        .put_app_credentials(&org, &agent, creds.clone())
        .await
        .unwrap();

    // 1. Non-positive and overflowing `expires_in` fail closed with Decode instead of panicking.
    for bad_expires in [0_i64, -10_i64, i64::MAX] {
        *state.oauth_custom_response.lock().unwrap() = Some(json!({
            "access_token": "lin_oauth_bad_exp",
            "token_type": "Bearer",
            "expires_in": bad_expires
        }));
        let err = oauth_client
            .exchange_client_credentials(&creds, &["read".into()])
            .await
            .expect_err("invalid expires_in must fail decode");
        assert!(matches!(err, LinearIdentityError::Decode(_)));
    }
    state.oauth_forms.lock().unwrap().clear();

    // 2. Concurrent proactive refreshes for the same `(org_id, agent_id)` serialize via singleflight
    //    so only ONE `grant_type=refresh_token` request is sent.
    token_store
        .put_token(
            &org,
            &agent,
            LinearAgentToken::new(
                OAuthSecret::new_bearer_token("lin_oauth_near_exp"),
                Some(OAuthSecret::new_secret("lin_refresh_initial")),
                vec!["read".into(), "write".into()],
                Some(Utc::now() + ChronoDuration::seconds(30)),
                Utc::now(),
            ),
        )
        .await
        .unwrap();
    *state.oauth_delay.lock().unwrap() = Some(Duration::from_millis(60));
    let (r1, r2) = tokio::join!(
        oauth_client.get_valid_access_token(token_store.as_ref(), &org, &agent, Utc::now()),
        oauth_client.get_valid_access_token(token_store.as_ref(), &org, &agent, Utc::now()),
    );
    assert_eq!(
        r1.unwrap().access_token.expose(),
        "lin_oauth_refreshed_token_02"
    );
    assert_eq!(
        r2.unwrap().access_token.expose(),
        "lin_oauth_refreshed_token_02"
    );
    assert_eq!(
        state.oauth_forms.lock().unwrap().len(),
        1,
        "singleflight lock must collapse concurrent refresh_token exchanges to 1 HTTP request"
    );

    // 3. Transient proactive refresh error while token is still unexpired falls back to cached token.
    token_store
        .put_token(
            &org,
            &agent,
            LinearAgentToken::new(
                OAuthSecret::new_bearer_token("lin_oauth_still_valid_in_leeway"),
                Some(OAuthSecret::new_secret("lin_refresh_leeway")),
                vec!["read".into()],
                Some(Utc::now() + ChronoDuration::seconds(45)),
                Utc::now(),
            ),
        )
        .await
        .unwrap();
    *state.fail_next_oauth_with.lock().unwrap() = Some((
        StatusCode::SERVICE_UNAVAILABLE,
        "oauth temporarily down".into(),
    ));
    let fallback = oauth_client
        .get_valid_access_token(token_store.as_ref(), &org, &agent, Utc::now())
        .await
        .expect("still-valid token must fall back during proactive leeway failure");
    assert_eq!(
        fallback.access_token.expose(),
        "lin_oauth_still_valid_in_leeway"
    );

    // 4. `client_credentials` refresh preserves scopes when server omits `scope`.
    token_store
        .put_token(
            &org,
            &agent,
            LinearAgentToken::new(
                OAuthSecret::new_bearer_token("lin_oauth_cc_near_exp"),
                None,
                vec!["read".into(), "app:assignable".into()],
                Some(Utc::now() + ChronoDuration::seconds(10)),
                Utc::now(),
            ),
        )
        .await
        .unwrap();
    *state.oauth_custom_response.lock().unwrap() = Some(json!({
        "access_token": "lin_oauth_cc_fresh",
        "token_type": "Bearer",
        "expires_in": 3600
    }));
    let cc_refreshed = oauth_client
        .get_valid_access_token(token_store.as_ref(), &org, &agent, Utc::now())
        .await
        .unwrap();
    assert_eq!(cc_refreshed.scopes, vec!["read", "app:assignable"]);

    // 5. HTTP 401 on GraphQL mutation forces a single token refresh and retries cleanly.
    *state.fail_next_graphql_with.lock().unwrap() =
        Some((StatusCode::UNAUTHORIZED, "revoked token".into()));
    *state.oauth_custom_response.lock().unwrap() = Some(json!({
        "access_token": "lin_oauth_planner_token",
        "token_type": "Bearer",
        "expires_in": 3600
    }));
    let gql_svc = AgentIdentityGraphqlService::new(
        registry.clone(),
        token_store.clone(),
        oauth_client.clone(),
        graphql_client.clone(),
    );
    let comment = gql_svc
        .post_attributed_comment(&org, &agent, "lin-issue-401", "Retried after 401")
        .await
        .expect("401 should force refresh and succeed on single retry");
    assert_eq!(comment.author_id.as_deref(), Some("lin-actor-planner"));

    // 6. Cancellation safety: if an ack times out during a slow rotating OAuth refresh, the
    //    detached background refresh still persists the rotated refresh token into `token_store`.
    token_store
        .put_token(
            &org,
            &agent,
            LinearAgentToken::new(
                OAuthSecret::new_bearer_token("lin_oauth_expired_old"),
                Some(OAuthSecret::new_secret("lin_refresh_old_single_use")),
                vec!["read".into(), "write".into()],
                Some(Utc::now() - ChronoDuration::seconds(10)),
                Utc::now() - ChronoDuration::hours(1),
            ),
        )
        .await
        .unwrap();
    *state.oauth_delay.lock().unwrap() = Some(Duration::from_millis(200));
    *state.oauth_custom_response.lock().unwrap() = Some(json!({
        "access_token": "lin_oauth_rotated_access",
        "refresh_token": "lin_refresh_rotated_new",
        "token_type": "Bearer",
        "expires_in": 3600
    }));
    let ack_svc = AgentSessionAckService::new(
        cfg,
        registry,
        token_store.clone(),
        oauth_client,
        graphql_client,
        availability,
    )
    .unwrap();
    let now = Utc::now();
    let timeout_evt = NormalizedLinearEvent {
        dedupe_key: "agent_session:sess-cancel-safe:created:1".into(),
        resource: ResourceKind::AgentSession,
        action: "created".into(),
        entity_id: "sess-cancel-safe".into(),
        created_at: Some(now),
        updated_at: now,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: now,
        source: EventSource::Subscription,
        field_shape: vec!["id".into()],
        issue: None,
        comment: None,
        agent_session: Some(LinearAgentSessionEventSnapshot {
            issue_id: Some("lin-issue-1".into()),
            app_user_id: Some("lin-actor-planner".into()),
            actor_id: None,
            status: Some("pending".into()),
            prompt_body: None,
            assignee_id: None,
            delegate_id: None,
        }),
    };
    let timeout_err = ack_svc
        .handle_event(&org, &timeout_evt)
        .await
        .expect_err("ack must time out while slow refresh is running");
    assert!(matches!(
        timeout_err,
        LinearIdentityError::AckTimeout { .. }
    ));

    // Wait deterministically for the detached refresh task to persist rotated credentials.
    wait_until_token_access_equals(&token_store, &org, &agent, "lin_oauth_rotated_access").await;
    let persisted = token_store
        .get_token(&org, &agent)
        .await
        .unwrap()
        .expect("rotated token must be persisted even after caller timed out");
    assert_eq!(persisted.access_token.expose(), "lin_oauth_rotated_access");
    assert_eq!(
        persisted.refresh_token.as_ref().map(OAuthSecret::expose),
        Some("lin_refresh_rotated_new")
    );

    // 7. Forced 401 refresh preserves stored token on transient OAuth 503, and deletes ONLY on
    //    permanent OAuth rejection (`invalid_grant`).
    *state.fail_next_graphql_with.lock().unwrap() =
        Some((StatusCode::UNAUTHORIZED, "revoked token".into()));
    *state.fail_next_oauth_with.lock().unwrap() =
        Some((StatusCode::SERVICE_UNAVAILABLE, "oauth 503 blip".into()));
    assert!(
        gql_svc
            .post_attributed_comment(&org, &agent, "lin-issue-503", "fails transiently")
            .await
            .is_err()
    );
    let still_stored = token_store
        .get_token(&org, &agent)
        .await
        .unwrap()
        .expect("transient 503 during forced refresh must NOT delete stored credentials");
    assert_eq!(
        still_stored.refresh_token.as_ref().map(OAuthSecret::expose),
        Some("lin_refresh_rotated_new")
    );
    assert_eq!(still_stored.scopes, vec!["read", "write"]);

    *state.fail_next_graphql_with.lock().unwrap() =
        Some((StatusCode::UNAUTHORIZED, "revoked token".into()));
    *state.fail_next_oauth_with.lock().unwrap() = Some((
        StatusCode::BAD_REQUEST,
        r#"{"error":"invalid_grant","error_description":"refresh token revoked"}"#.into(),
    ));
    assert!(
        gql_svc
            .post_attributed_comment(&org, &agent, "lin-issue-ig", "fails permanently")
            .await
            .is_err()
    );
    assert!(
        token_store.get_token(&org, &agent).await.unwrap().is_none(),
        "permanent invalid_grant rejection must delete invalidated credentials"
    );

    // 8. Fast-path `<2s` ack does NOT stall behind a slow proactive leeway refresh while the
    //    cached token is still unexpired, yet the background refresh still updates `token_store`.
    token_store
        .put_token(
            &org,
            &agent,
            LinearAgentToken::new(
                OAuthSecret::new_bearer_token("lin_oauth_valid_in_leeway"),
                Some(OAuthSecret::new_secret("lin_refresh_bg")),
                vec!["read".into(), "write".into()],
                Some(Utc::now() + ChronoDuration::seconds(30)),
                Utc::now(),
            ),
        )
        .await
        .unwrap();
    let (bg_oauth_entered, bg_oauth_release) = state.enqueue_oauth_gate();
    *state.oauth_custom_response.lock().unwrap() = Some(json!({
        "access_token": "lin_oauth_bg_refreshed",
        "refresh_token": "lin_refresh_bg_rotated",
        "token_type": "Bearer",
        "expires_in": 3600
    }));
    let fast_evt = NormalizedLinearEvent {
        dedupe_key: "agent_session:sess-fast-leeway:created:1".into(),
        resource: ResourceKind::AgentSession,
        action: "created".into(),
        entity_id: "sess-fast-leeway".into(),
        created_at: Some(Utc::now()),
        updated_at: Utc::now(),
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into()],
        issue: None,
        comment: None,
        agent_session: Some(LinearAgentSessionEventSnapshot {
            issue_id: Some("lin-issue-1".into()),
            app_user_id: Some("lin-actor-planner".into()),
            actor_id: None,
            status: Some("pending".into()),
            prompt_body: None,
            assignee_id: None,
            delegate_id: None,
        }),
    };
    assert!(
        matches!(
            ack_svc.handle_event(&org, &fast_evt).await.unwrap(),
            AgentSessionAckOutcome::Acked(_)
        ),
        "unexpired leeway token must ack immediately without waiting for slow proactive refresh"
    );
    bg_oauth_entered.await.unwrap();
    bg_oauth_release.send(None).unwrap();
    wait_until_token_access_equals(&token_store, &org, &agent, "lin_oauth_bg_refreshed").await;
    assert_eq!(
        token_store
            .get_token(&org, &agent)
            .await
            .unwrap()
            .unwrap()
            .access_token
            .expose(),
        "lin_oauth_bg_refreshed"
    );
}

struct FlakyIdentityStore {
    inner: Arc<InMemoryLinearIdentityStore>,
    fail_next_actor_lookup: AtomicBool,
}

#[async_trait]
impl LinearIdentityStore for FlakyIdentityStore {
    async fn upsert_identity(
        &self,
        identity: &LinearAgentIdentity,
    ) -> Result<LinearAgentIdentity, LinearIdentityError> {
        self.inner.upsert_identity(identity).await
    }

    async fn get_by_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<LinearAgentIdentity>, LinearIdentityError> {
        self.inner.get_by_agent(org_id, agent_id).await
    }

    async fn get_by_actor(
        &self,
        org_id: &OrgId,
        linear_actor_id: &str,
    ) -> Result<Option<LinearAgentIdentity>, LinearIdentityError> {
        if self.fail_next_actor_lookup.swap(false, Ordering::AcqRel) {
            return Err(LinearIdentityError::Http("transient registry error".into()));
        }
        self.inner.get_by_actor(org_id, linear_actor_id).await
    }

    async fn get_by_mention_handle(
        &self,
        org_id: &OrgId,
        mention_handle: &str,
    ) -> Result<Option<LinearAgentIdentity>, LinearIdentityError> {
        self.inner
            .get_by_mention_handle(org_id, mention_handle)
            .await
    }

    async fn list_for_org(
        &self,
        org_id: &OrgId,
    ) -> Result<Vec<LinearAgentIdentity>, LinearIdentityError> {
        self.inner.list_for_org(org_id).await
    }

    async fn set_enabled(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        enabled: bool,
    ) -> Result<bool, LinearIdentityError> {
        self.inner.set_enabled(org_id, agent_id, enabled).await
    }

    async fn delete_by_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<bool, LinearIdentityError> {
        self.inner.delete_by_agent(org_id, agent_id).await
    }
}

#[tokio::test]
async fn round2_routing_envelope_prompt_priority_and_ack_prompt_coalescing() {
    let (base_url, state) = spawn_mock_linear_server().await;
    let cfg = mock_config(&base_url);
    let inner_store = Arc::new(InMemoryLinearIdentityStore::new());
    let flaky_store = Arc::new(FlakyIdentityStore {
        inner: Arc::clone(&inner_store),
        fail_next_actor_lookup: AtomicBool::new(false),
    });
    let registry = LinearIdentityRegistry::new(flaky_store.clone());
    let token_store = Arc::new(InMemoryLinearAgentTokenStore::new());
    let oauth_client = Arc::new(LinearOAuthClient::new(cfg.clone()).unwrap());
    let graphql_client = Arc::new(ReqwestLinearAgentGraphqlClient::new(cfg.clone()).unwrap());
    let availability = Arc::new(InMemoryAgentAvailabilityProvider::new());

    let org = OrgId::new("org_demo").unwrap();
    let planner = AgentId::new("agent_planner").unwrap();
    let builder = AgentId::new("agent_builder").unwrap();

    for (agent_id, actor_id, handle) in [
        (&planner, "lin-actor-planner", "planner"),
        (&builder, "lin-actor-builder", "builder"),
    ] {
        registry
            .register(RegisterLinearAgentIdentityRequest {
                org_id: org.clone(),
                agent_id: agent_id.clone(),
                eligibility: AgentIdentityEligibility::addressable(),
                linear_app_id: format!("app-{handle}"),
                linear_actor_id: actor_id.into(),
                oauth_client_id: format!("client-{handle}"),
                mention_handle: handle.into(),
                oauth_scopes: vec!["read".into(), "write".into()],
                enabled: true,
            })
            .await
            .unwrap();
    }
    token_store
        .put_token(
            &org,
            &planner,
            LinearAgentToken::new(
                OAuthSecret::new_bearer_token("lin_oauth_planner_token"),
                None,
                vec!["read".into(), "write".into()],
                Some(Utc::now() + ChronoDuration::hours(1)),
                Utc::now(),
            ),
        )
        .await
        .unwrap();

    // 1. Envelope prompt priority: envelope-level `promptContext` / `agentActivity.content.body`
    //    beats persisted `data.comment.body`, and whitespace-only prompts are ignored.
    let now = Utc::now();
    let shadowed_envelope = json!({
        "data": {
            "agentSessionEvent": {
                "action": "prompted",
                "type": "AgentSession",
                "promptContext": "Follow-up prompt for @builder",
                "data": {
                    "id": "as-shadow-1",
                    "createdAt": now.to_rfc3339(),
                    "updatedAt": now.to_rfc3339(),
                    "status": "active",
                    "prompt": "   ",
                    "appUser": { "id": "lin-actor-planner" },
                    "comment": { "body": "Initial persisted comment body" }
                }
            }
        }
    });
    let extracted = extract_subscription_events("sub-shadow", &shadowed_envelope, now);
    assert_eq!(
        extracted[0]
            .agent_session
            .as_ref()
            .and_then(|s| s.prompt_body.as_deref()),
        Some("Follow-up prompt for @builder")
    );

    let router = LinearEventRouter::new(registry.clone());

    // 2. Transient registry failure during `route_issue` does NOT poison `issue_states`; retry succeeds.
    let issue_evt = NormalizedLinearEvent {
        dedupe_key: "issue:lin-issue-flaky:1".into(),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-issue-flaky".into(),
        created_at: Some(now),
        updated_at: now,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: now,
        source: EventSource::Subscription,
        field_shape: vec!["delegate".into(), "id".into()],
        issue: Some(LinearIssueEventSnapshot {
            delegate_id: Some("lin-actor-builder".into()),
            has_delegate_field: true,
            ..LinearIssueEventSnapshot::default()
        }),
        comment: None,
        agent_session: None,
    };
    flaky_store
        .fail_next_actor_lookup
        .store(true, Ordering::Release);
    assert!(router.route_event(&org, &issue_evt).await.is_err());
    let retried = router.route_event(&org, &issue_evt).await.unwrap();
    assert_eq!(retried.len(), 1);

    // 3. `route_comment` deduplicates unchanged mentions on `commentUpdated` and routes only new ones.
    let comment_create = NormalizedLinearEvent {
        dedupe_key: "comment:c1:1".into(),
        resource: ResourceKind::Comment,
        action: "create".into(),
        entity_id: "c1".into(),
        created_at: Some(now),
        updated_at: now,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: now,
        source: EventSource::Subscription,
        field_shape: vec!["body".into(), "id".into()],
        issue: None,
        comment: Some(LinearCommentEventSnapshot {
            issue_id: Some("lin-issue-1".into()),
            body: Some("Initial ping @planner".into()),
            author_id: Some("lin-human-1".into()),
            issue_assignee_id: None,
            issue_delegate_id: None,
        }),
        agent_session: None,
    };
    assert_eq!(
        router
            .route_event(&org, &comment_create)
            .await
            .unwrap()
            .len(),
        1
    );

    let mut comment_typo_edit = comment_create.clone();
    comment_typo_edit.action = "update".into();
    comment_typo_edit.comment.as_mut().unwrap().body =
        Some("Initial ping @planner (typo fix)".into());
    assert!(
        router
            .route_event(&org, &comment_typo_edit)
            .await
            .unwrap()
            .is_empty(),
        "typo edit with unchanged @planner must not re-dispatch"
    );

    let mut comment_add_builder = comment_typo_edit.clone();
    comment_add_builder.comment.as_mut().unwrap().body =
        Some("Initial ping @planner and also @builder".into());
    let added_actions = router
        .route_event(&org, &comment_add_builder)
        .await
        .unwrap();
    assert_eq!(added_actions.len(), 1);
    assert!(matches!(
        &added_actions[0],
        AgentRoutingAction::AgentMentioned { agent_id, .. } if agent_id == &builder
    ));

    // 4. `route_agent_session` suppresses unchanged-prompt `agentSessionUpdated` echoes while
    //    routing genuinely changed prompts (`A -> B -> A`).
    let make_session_evt = |dedupe: &str, action: &str, prompt: &str| NormalizedLinearEvent {
        dedupe_key: dedupe.into(),
        resource: ResourceKind::AgentSession,
        action: action.into(),
        entity_id: "as-echo-1".into(),
        created_at: Some(Utc::now()),
        updated_at: Utc::now(),
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into()],
        issue: None,
        comment: None,
        agent_session: Some(LinearAgentSessionEventSnapshot {
            issue_id: Some("lin-issue-1".into()),
            app_user_id: Some("lin-actor-planner".into()),
            actor_id: None,
            status: Some("active".into()),
            prompt_body: Some(prompt.into()),
            assignee_id: None,
            delegate_id: None,
        }),
    };
    let s_create = make_session_evt("d1", "create", "retry");
    assert_eq!(router.route_event(&org, &s_create).await.unwrap().len(), 1);
    let s_echo = make_session_evt("d2", "update", "retry");
    assert!(router.route_event(&org, &s_echo).await.unwrap().is_empty());
    let s_b = make_session_evt("d3", "update", "continue");
    assert_eq!(router.route_event(&org, &s_b).await.unwrap().len(), 1);
    let s_a_again = make_session_evt("d4", "update", "retry");
    assert_eq!(router.route_event(&org, &s_a_again).await.unwrap().len(), 1);

    // 5. Ack service: `A -> B -> A` prompt sequence acks all three, and an in-flight
    //    `agentSessionUpdated` echo (different event_key, same prompt) coalesces on the in-flight
    //    `created` leader so only ONE `agentActivityCreate` RPC is sent.
    let ack_svc = AgentSessionAckService::new(
        cfg,
        registry,
        token_store,
        oauth_client,
        graphql_client,
        availability,
    )
    .unwrap();

    let (create_entered, create_release) = state.enqueue_graphql_gate();
    let inflight_create = make_session_evt("d-inflight-1", "create", "retry");
    let inflight_echo = make_session_evt("d-inflight-2", "update", "retry");
    let svc_1 = ack_svc.clone();
    let svc_2 = ack_svc.clone();
    let org_1 = org.clone();
    let org_2 = org.clone();
    let t_create = tokio::spawn(async move { svc_1.handle_event(&org_1, &inflight_create).await });
    create_entered.await.unwrap();
    let t_echo = tokio::spawn(async move { svc_2.handle_event(&org_2, &inflight_echo).await });
    wait_until_waiter_registered(&ack_svc, &org, "as-echo-1", 1).await;
    create_release.send(None).unwrap();
    let res_1 = t_create.await.unwrap();
    let res_2 = t_echo.await.unwrap();
    assert!(matches!(res_1.unwrap(), AgentSessionAckOutcome::Acked(_)));
    assert!(
        matches!(
            res_2.unwrap(),
            AgentSessionAckOutcome::DuplicateSuppressed { .. }
        ),
        "in-flight echo with same prompt must coalesce and suppress"
    );
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 1);

    // Now B then A again on `update` fallback: both MUST ack!
    let ack_b = make_session_evt("d-aba-2", "update", "continue");
    assert!(matches!(
        ack_svc.handle_event(&org, &ack_b).await.unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    let ack_a_again = make_session_evt("d-aba-3", "update", "retry");
    assert!(matches!(
        ack_svc.handle_event(&org, &ack_a_again).await.unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn round3_concurrency_fast_path_oauth_activity_type_and_dual_stream_dedupe() {
    let (base_url, state) = spawn_mock_linear_server().await;
    let cfg = mock_config(&base_url);
    let identity_store = Arc::new(InMemoryLinearIdentityStore::new());
    let registry = LinearIdentityRegistry::new(identity_store);
    let token_store = Arc::new(InMemoryLinearAgentTokenStore::new());
    let oauth_client = Arc::new(LinearOAuthClient::new(cfg.clone()).unwrap());
    let graphql_client = Arc::new(ReqwestLinearAgentGraphqlClient::new(cfg.clone()).unwrap());
    let availability = Arc::new(InMemoryAgentAvailabilityProvider::new());

    let org = OrgId::new("org_demo").unwrap();
    let planner = AgentId::new("agent_planner").unwrap();

    registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org.clone(),
            agent_id: planner.clone(),
            eligibility: AgentIdentityEligibility::addressable(),
            linear_app_id: "app-planner".into(),
            linear_actor_id: "lin-actor-planner".into(),
            oauth_client_id: "client-planner".into(),
            mention_handle: "planner".into(),
            oauth_scopes: vec!["read".into(), "write".into()],
            enabled: true,
        })
        .await
        .unwrap();
    token_store
        .put_app_credentials(
            &org,
            &planner,
            LinearOAuthAppCredentials {
                client_id: "client-planner".into(),
                client_secret: OAuthSecret::new_secret("client_secret_r3"),
                redirect_uri: None,
            },
        )
        .await
        .unwrap();
    token_store
        .put_token(
            &org,
            &planner,
            LinearAgentToken::new(
                OAuthSecret::new_bearer_token("lin_oauth_planner_token"),
                Some(OAuthSecret::new_secret("lin_refresh_r3")),
                vec!["read".into(), "write".into()],
                Some(Utc::now() + ChronoDuration::seconds(30)),
                Utc::now(),
            ),
        )
        .await
        .unwrap();

    // 1. Multiple fast-path calls during leeway with a slow OAuth endpoint spawn ONLY ONE
    //    background refresh task (no FIFO mutex queue buildup).
    let (r3_oauth_entered, r3_oauth_release) = state.enqueue_oauth_gate();
    *state.oauth_custom_response.lock().unwrap() = Some(json!({
        "access_token": "lin_oauth_r3_refreshed",
        "refresh_token": "lin_refresh_r3_next",
        "token_type": "Bearer",
        "expires_in": 3600
    }));
    let now = Utc::now();
    let first_tok = oauth_client
        .get_valid_access_token_for_fast_path(
            token_store.clone(),
            org.clone(),
            planner.clone(),
            now,
        )
        .await
        .unwrap();
    assert_eq!(first_tok.access_token.expose(), "lin_oauth_planner_token");
    r3_oauth_entered.await.unwrap();
    for _ in 0..3 {
        let tok = oauth_client
            .get_valid_access_token_for_fast_path(
                token_store.clone(),
                org.clone(),
                planner.clone(),
                now,
            )
            .await
            .unwrap();
        assert_eq!(tok.access_token.expose(), "lin_oauth_planner_token");
    }
    r3_oauth_release.send(None).unwrap();
    wait_until_token_access_equals(&token_store, &org, &planner, "lin_oauth_r3_refreshed").await;
    assert_eq!(
        state.oauth_forms.lock().unwrap().len(),
        1,
        "fast-path try_lock_owned must prevent duplicate queued background refreshes"
    );

    // 2. Transient HTTP 403 WAF/CDN block during forced 401 refresh preserves stored credentials.
    let gql_svc = AgentIdentityGraphqlService::new(
        registry.clone(),
        token_store.clone(),
        oauth_client.clone(),
        graphql_client.clone(),
    );
    *state.fail_next_graphql_with.lock().unwrap() =
        Some((StatusCode::UNAUTHORIZED, "revoked".into()));
    *state.fail_next_oauth_with.lock().unwrap() = Some((
        StatusCode::FORBIDDEN,
        "<html>Edge WAF rate block</html>".into(),
    ));
    assert!(
        gql_svc
            .post_attributed_comment(&org, &planner, "lin-issue-403", "blocked by waf")
            .await
            .is_err()
    );
    assert!(
        token_store
            .get_token(&org, &planner)
            .await
            .unwrap()
            .is_some(),
        "non-OAuth HTTP 403 WAF response must not wipe stored credentials"
    );

    // 3. `/agentActivity/content/type` filtering: agent-authored `thought` activity short-circuits
    //    `prompt_body` to `None` (never falling back to persisted `/comment/body`), while `prompt`
    //    activity IS extracted.
    let thought_envelope = json!({
        "data": {
            "agentSessionEvent": {
                "action": "updated",
                "type": "AgentSession",
                "agentActivity": {
                    "content": {
                        "type": "thought",
                        "body": "Request received — starting work now."
                    }
                },
                "data": {
                    "id": "as-thought-filter",
                    "createdAt": now.to_rfc3339(),
                    "updatedAt": now.to_rfc3339(),
                    "status": "active",
                    "appUser": { "id": "lin-actor-planner" },
                    "comment": { "body": "Original user prompt" }
                }
            }
        }
    });
    let thought_events = extract_subscription_events("sub-thought", &thought_envelope, now);
    assert_eq!(
        thought_events[0]
            .agent_session
            .as_ref()
            .and_then(|s| s.prompt_body.as_deref()),
        None
    );

    let prompt_envelope = json!({
        "data": {
            "agentSessionEvent": {
                "action": "prompted",
                "type": "AgentSession",
                "agentActivity": {
                    "content": {
                        "type": "prompt",
                        "body": "Explicit user follow-up"
                    }
                },
                "data": {
                    "id": "as-thought-filter",
                    "createdAt": now.to_rfc3339(),
                    "updatedAt": now.to_rfc3339(),
                    "status": "active",
                    "appUser": { "id": "lin-actor-planner" },
                    "comment": { "body": "Original user prompt" }
                }
            }
        }
    });
    let prompt_events = extract_subscription_events("sub-prompt", &prompt_envelope, now);
    assert_eq!(
        prompt_events[0]
            .agent_session
            .as_ref()
            .and_then(|s| s.prompt_body.as_deref()),
        Some("Explicit user follow-up")
    );

    // 4. Router dual-stream `updated` -> trailing `prompted` duplicate suppression AND promptless
    //    event preservation (does not erase prior prompt hash).
    let router = LinearEventRouter::new(registry.clone());
    let t1 = Utc::now();
    let t2 = t1 + ChronoDuration::seconds(2);
    let make_session_evt =
        |session_id: &str, dedupe: &str, action: &str, prompt: Option<&str>, ts| {
            NormalizedLinearEvent {
                dedupe_key: dedupe.into(),
                resource: ResourceKind::AgentSession,
                action: action.into(),
                entity_id: session_id.into(),
                created_at: Some(ts),
                updated_at: ts,
                has_server_timestamp: true,
                has_updated_at: true,
                observed_at: ts,
                source: EventSource::Subscription,
                field_shape: vec!["id".into()],
                issue: None,
                comment: None,
                agent_session: Some(LinearAgentSessionEventSnapshot {
                    issue_id: Some("lin-issue-1".into()),
                    app_user_id: Some("lin-actor-planner".into()),
                    actor_id: None,
                    status: Some("active".into()),
                    prompt_body: prompt.map(str::to_string),
                    assignee_id: None,
                    delegate_id: None,
                }),
            }
        };

    let upd_first = make_session_evt("as-dual", "d-u1", "update", Some("check ci"), t1);
    assert_eq!(router.route_event(&org, &upd_first).await.unwrap().len(), 1);
    let trailing_prompted = make_session_evt("as-dual", "d-p1", "prompted", Some("check ci"), t1);
    assert!(
        router
            .route_event(&org, &trailing_prompted)
            .await
            .unwrap()
            .is_empty(),
        "trailing prompted for same (prompt_hash, updated_at) after update fallback must suppress"
    );
    // Legitimate later identical prompted turn at t2 DOES route.
    let later_prompted = make_session_evt("as-dual", "d-p2", "prompted", Some("check ci"), t2);
    assert_eq!(
        router
            .route_event(&org, &later_prompted)
            .await
            .unwrap()
            .len(),
        1
    );
    // Promptless created/prompted event must NOT erase the recorded prompt hash.
    let promptless = make_session_evt("as-dual", "d-empty", "prompted", None, t2);
    assert_eq!(
        router.route_event(&org, &promptless).await.unwrap().len(),
        1
    );
    let stale_echo = make_session_evt("as-dual", "d-echo", "update", Some("check ci"), t2);
    assert!(
        router
            .route_event(&org, &stale_echo)
            .await
            .unwrap()
            .is_empty(),
        "promptless event must not erase prior session_states prompt hash"
    );

    // 5. Ack service: two-way in-flight prompt coalescing (`update` arrives before `prompted`),
    //    AND out-of-order concurrent commit ordering (`A` starts slow, `B` finishes first, then
    //    `A` finishes — `latest_prompts` MUST retain `B`!).
    let ack_svc = AgentSessionAckService::new(
        cfg,
        registry,
        token_store,
        oauth_client,
        graphql_client,
        availability,
    )
    .unwrap();
    state.graphql_requests.lock().unwrap().clear();

    let (upd_entered, upd_release) = state.enqueue_graphql_gate();
    let ts_2way = Utc::now();
    let upd_in_flight = make_session_evt("as-2way", "k-u1", "update", Some("same prompt"), ts_2way);
    let prompted_trailing =
        make_session_evt("as-2way", "k-p1", "prompted", Some("same prompt"), ts_2way);
    let s1 = ack_svc.clone();
    let s2 = ack_svc.clone();
    let o1 = org.clone();
    let o2 = org.clone();
    let t_u = tokio::spawn(async move { s1.handle_event(&o1, &upd_in_flight).await });
    upd_entered.await.unwrap();
    let t_p = tokio::spawn(async move { s2.handle_event(&o2, &prompted_trailing).await });
    wait_until_waiter_registered(&ack_svc, &org, "as-2way", 1).await;
    upd_release.send(None).unwrap();
    let r_u = t_u.await.unwrap();
    let r_p = t_p.await.unwrap();
    assert!(matches!(r_u.unwrap(), AgentSessionAckOutcome::Acked(_)));
    assert!(
        matches!(
            r_p.unwrap(),
            AgentSessionAckOutcome::DuplicateSuppressed { .. }
        ),
        "prompted arriving while update for same prompt is in flight must coalesce"
    );
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 1);

    // Out-of-order completion test: prompt A (slow) starts before prompt B (fast).
    let (ooo_a_entered, ooo_a_release) = state.enqueue_graphql_gate();
    let evt_a = make_session_evt(
        "as-ooo",
        "k-ooo-a",
        "prompted",
        Some("prompt-A"),
        Utc::now(),
    );
    let evt_b = make_session_evt(
        "as-ooo",
        "k-ooo-b",
        "prompted",
        Some("prompt-B"),
        Utc::now(),
    );
    let sa = ack_svc.clone();
    let oa = org.clone();
    let task_a = tokio::spawn(async move { sa.handle_event(&oa, &evt_a).await });
    ooo_a_entered.await.unwrap();
    let rb = ack_svc.handle_event(&org, &evt_b).await;
    ooo_a_release.send(None).unwrap();
    let ra = task_a.await.unwrap();
    assert!(matches!(ra.unwrap(), AgentSessionAckOutcome::Acked(_)));
    assert!(matches!(rb.unwrap(), AgentSessionAckOutcome::Acked(_)));

    // After both commit, `latest_prompts` must still hold `prompt-B` (the newer leader), so an
    // `agentSessionUpdated` echo carrying `prompt-B` MUST be suppressed.
    let echo_b = make_session_evt(
        "as-ooo",
        "k-ooo-b-echo",
        "update",
        Some("prompt-B"),
        Utc::now(),
    );
    assert!(
        matches!(
            ack_svc.handle_event(&org, &echo_b).await.unwrap(),
            AgentSessionAckOutcome::DuplicateSuppressed { .. }
        ),
        "older slow ack A must not overwrite newer ack B in latest_prompts"
    );
}

#[tokio::test]
async fn round4_non_prompt_short_circuit_ack_dual_stream_and_oauth_clock() {
    let (base_url, state) = spawn_mock_linear_server().await;
    let cfg = mock_config(&base_url);
    let identity_store = Arc::new(InMemoryLinearIdentityStore::new());
    let registry = LinearIdentityRegistry::new(identity_store);
    let token_store = Arc::new(InMemoryLinearAgentTokenStore::new());
    let oauth_client = Arc::new(LinearOAuthClient::new(cfg.clone()).unwrap());
    let graphql_client = Arc::new(ReqwestLinearAgentGraphqlClient::new(cfg.clone()).unwrap());
    let availability = Arc::new(InMemoryAgentAvailabilityProvider::new());

    let org = OrgId::new("org_demo").unwrap();
    let planner = AgentId::new("agent_planner").unwrap();

    registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org.clone(),
            agent_id: planner.clone(),
            eligibility: AgentIdentityEligibility::addressable(),
            linear_app_id: "app-planner".into(),
            linear_actor_id: "lin-actor-planner".into(),
            oauth_client_id: "client-planner".into(),
            mention_handle: "planner".into(),
            oauth_scopes: vec!["read".into(), "write".into()],
            enabled: true,
        })
        .await
        .unwrap();
    token_store
        .put_app_credentials(
            &org,
            &planner,
            LinearOAuthAppCredentials {
                client_id: "client-planner".into(),
                client_secret: OAuthSecret::new_secret("client_secret_r4"),
                redirect_uri: None,
            },
        )
        .await
        .unwrap();
    token_store
        .put_token(
            &org,
            &planner,
            LinearAgentToken::new(
                OAuthSecret::new_bearer_token("lin_oauth_planner_token"),
                Some(OAuthSecret::new_secret("lin_refresh_r4")),
                vec!["read".into(), "write".into()],
                Some(Utc::now() + ChronoDuration::hours(1)),
                Utc::now(),
            ),
        )
        .await
        .unwrap();

    let ack_svc = AgentSessionAckService::new(
        cfg,
        registry.clone(),
        token_store.clone(),
        oauth_client.clone(),
        graphql_client,
        availability,
    )
    .unwrap();
    let router = LinearEventRouter::new(registry);

    // 1. `A -> B -> thought-with-comment-A`: non-`prompt` agentActivity types short-circuit
    //    `prompt_body` to `None` so neither `AgentSessionAckService` nor `LinearEventRouter`
    //    re-triggers on the session's initial persisted `/comment/body`.
    let now = Utc::now();
    for activity_type in ["thought", "response", "action", "error", "elicitation"] {
        let env = json!({
            "data": {
                "agentSessionEvent": {
                    "action": "updated",
                    "type": "AgentSession",
                    "agentActivity": {
                        "content": {
                            "type": activity_type,
                            "body": "Internal agent status update"
                        }
                    },
                    "data": {
                        "id": "as-aba-thought",
                        "createdAt": now.to_rfc3339(),
                        "updatedAt": now.to_rfc3339(),
                        "status": "active",
                        "appUser": { "id": "lin-actor-planner" },
                        "comment": { "body": "Initial prompt A" }
                    }
                }
            }
        });
        let extracted = extract_subscription_events("sub-non-prompt", &env, now);
        assert_eq!(
            extracted[0]
                .agent_session
                .as_ref()
                .and_then(|s| s.prompt_body.as_deref()),
            None,
            "activity type `{activity_type}` must short-circuit prompt_body to None"
        );
        assert!(matches!(
            ack_svc.handle_event(&org, &extracted[0]).await.unwrap(),
            AgentSessionAckOutcome::Ignored { .. }
        ));
        assert!(
            router
                .route_event(&org, &extracted[0])
                .await
                .unwrap()
                .is_empty()
        );
    }

    let make_session_evt =
        |session_id: &str, dedupe: &str, action: &str, prompt: Option<&str>, ts| {
            NormalizedLinearEvent {
                dedupe_key: dedupe.into(),
                resource: ResourceKind::AgentSession,
                action: action.into(),
                entity_id: session_id.into(),
                created_at: Some(ts),
                updated_at: ts,
                has_server_timestamp: true,
                has_updated_at: true,
                observed_at: ts,
                source: EventSource::Subscription,
                field_shape: vec!["id".into()],
                issue: None,
                comment: None,
                agent_session: Some(LinearAgentSessionEventSnapshot {
                    issue_id: Some("lin-issue-1".into()),
                    app_user_id: Some("lin-actor-planner".into()),
                    actor_id: None,
                    status: Some("active".into()),
                    prompt_body: prompt.map(str::to_string),
                    assignee_id: None,
                    delegate_id: None,
                }),
            }
        };

    // 2. Sequential dual-stream suppression in `AgentSessionAckService`: completed `update`
    //    fallback suppresses a trailing `prompted` for the exact same `(prompt_hash, updated_at)`,
    //    while a later legitimate `prompted` turn at `t2` still acks.
    let t1 = Utc::now();
    let t2 = t1 + ChronoDuration::seconds(2);
    let seq_upd = make_session_evt("as-seq-dual", "k-seq-u1", "update", Some("deploy"), t1);
    assert!(matches!(
        ack_svc.handle_event(&org, &seq_upd).await.unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    let seq_prompted = make_session_evt("as-seq-dual", "k-seq-p1", "prompted", Some("deploy"), t1);
    assert!(
        matches!(
            ack_svc.handle_event(&org, &seq_prompted).await.unwrap(),
            AgentSessionAckOutcome::DuplicateSuppressed { .. }
        ),
        "trailing prompted after completed update fallback for same (prompt, updated_at) must suppress"
    );
    let seq_later = make_session_evt("as-seq-dual", "k-seq-p2", "prompted", Some("deploy"), t2);
    assert!(matches!(
        ack_svc.handle_event(&org, &seq_later).await.unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 2);

    // 3. Coalesced follower records its own `composite_dedupe_key` in `completed` on leader
    //    success so a subsequent WebSocket reconnect replay of `k-coal-p1` stays suppressed even
    //    after `latest_prompts` moves on to a newer prompt.
    state.graphql_requests.lock().unwrap().clear();
    let (coal_entered, coal_release) = state.enqueue_graphql_gate();
    let t_coal = Utc::now();
    let coal_upd = make_session_evt(
        "as-coal-replay",
        "k-coal-u1",
        "update",
        Some("status"),
        t_coal,
    );
    let coal_p = make_session_evt(
        "as-coal-replay",
        "k-coal-p1",
        "prompted",
        Some("status"),
        t_coal,
    );
    let s1 = ack_svc.clone();
    let s2 = ack_svc.clone();
    let o1 = org.clone();
    let o2 = org.clone();
    let t_u = tokio::spawn(async move { s1.handle_event(&o1, &coal_upd).await });
    coal_entered.await.unwrap();
    let t_p = tokio::spawn(async move { s2.handle_event(&o2, &coal_p).await });
    wait_until_waiter_registered(&ack_svc, &org, "as-coal-replay", 1).await;
    coal_release.send(None).unwrap();
    let r_u = t_u.await.unwrap();
    let r_p = t_p.await.unwrap();
    assert!(matches!(r_u.unwrap(), AgentSessionAckOutcome::Acked(_)));
    assert!(matches!(
        r_p.unwrap(),
        AgentSessionAckOutcome::DuplicateSuppressed { .. }
    ));
    // Advance `latest_prompts` to a different prompt so suppression MUST rely on `completed`.
    let next_turn = make_session_evt(
        "as-coal-replay",
        "k-coal-next",
        "prompted",
        Some("next task"),
        t_coal + ChronoDuration::seconds(3),
    );
    assert!(matches!(
        ack_svc.handle_event(&org, &next_turn).await.unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    // Replaying `k-coal-p1` after reconnect MUST still be suppressed!
    let replay_p = make_session_evt(
        "as-coal-replay",
        "k-coal-p1",
        "prompted",
        Some("status"),
        t_coal,
    );
    assert!(
        matches!(
            ack_svc.handle_event(&org, &replay_p).await.unwrap(),
            AgentSessionAckOutcome::DuplicateSuppressed { .. }
        ),
        "replaying coalesced follower key k-coal-p1 must be suppressed via completed cache"
    );
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 2);

    // 4. Overlapping distinct `prompted` turns (`A#1 slow -> B#2 fast -> A#3`) must NOT collapse
    //    `A#3` onto stale in-flight `A#1`: all three ack independently and `A#3` wins
    //    `latest_prompts`.
    state.graphql_requests.lock().unwrap().clear();
    let (ov_a1_entered, ov_a1_release) = state.enqueue_graphql_gate();
    let t_overlap = Utc::now();
    let turn_a1 = make_session_evt(
        "as-overlap",
        "k-ov-a1",
        "prompted",
        Some("retry"),
        t_overlap,
    );
    let turn_b2 = make_session_evt(
        "as-overlap",
        "k-ov-b2",
        "prompted",
        Some("continue"),
        t_overlap + ChronoDuration::seconds(1),
    );
    let turn_a3 = make_session_evt(
        "as-overlap",
        "k-ov-a3",
        "prompted",
        Some("retry"),
        t_overlap + ChronoDuration::seconds(2),
    );
    let sa1 = ack_svc.clone();
    let oa1 = org.clone();
    let task_a1 = tokio::spawn(async move { sa1.handle_event(&oa1, &turn_a1).await });
    ov_a1_entered.await.unwrap();
    let rb2 = ack_svc.handle_event(&org, &turn_b2).await;
    let ra3 = ack_svc.handle_event(&org, &turn_a3).await;
    ov_a1_release.send(None).unwrap();
    let ra1 = task_a1.await.unwrap();
    assert!(matches!(ra1.unwrap(), AgentSessionAckOutcome::Acked(_)));
    assert!(matches!(rb2.unwrap(), AgentSessionAckOutcome::Acked(_)));
    assert!(
        matches!(ra3.unwrap(), AgentSessionAckOutcome::Acked(_)),
        "distinct overlapping prompted turn A#3 must NOT coalesce onto stale in-flight A#1"
    );
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 3);

    // `A#3` has the highest `leader_id`, so a subsequent `update` echo of `retry` is suppressed.
    let echo_a3 = make_session_evt(
        "as-overlap",
        "k-ov-echo-a3",
        "update",
        Some("retry"),
        t_overlap + ChronoDuration::seconds(3),
    );
    assert!(matches!(
        ack_svc.handle_event(&org, &echo_a3).await.unwrap(),
        AgentSessionAckOutcome::DuplicateSuppressed { .. }
    ));

    // 5. Fast-path proactive refresh honors a caller-supplied simulated future `now` inside
    //    `token_refresh_leeway` rather than ignoring `now` and falling back solely to `Utc::now()`.
    state.oauth_forms.lock().unwrap().clear();
    *state.oauth_delay.lock().unwrap() = None;
    *state.oauth_custom_response.lock().unwrap() = Some(json!({
        "access_token": "lin_oauth_r4_future_clock_refreshed",
        "refresh_token": "lin_refresh_r4_next",
        "token_type": "Bearer",
        "expires_in": 3600
    }));
    let expires_at = Utc::now() + ChronoDuration::minutes(30);
    token_store
        .put_token(
            &org,
            &planner,
            LinearAgentToken::new(
                OAuthSecret::new_bearer_token("lin_oauth_r4_cached"),
                Some(OAuthSecret::new_secret("lin_refresh_r4_clock")),
                vec!["read".into(), "write".into()],
                Some(expires_at),
                Utc::now(),
            ),
        )
        .await
        .unwrap();
    // Simulate `now` 29m30s in the future (unexpired, yet inside the 120s leeway window).
    let simulated_now = expires_at - ChronoDuration::seconds(30);
    let fast_tok = oauth_client
        .get_valid_access_token_for_fast_path(
            token_store.clone(),
            org.clone(),
            planner.clone(),
            simulated_now,
        )
        .await
        .unwrap();
    assert_eq!(fast_tok.access_token.expose(), "lin_oauth_r4_cached");
    wait_until_token_access_equals(
        &token_store,
        &org,
        &planner,
        "lin_oauth_r4_future_clock_refreshed",
    )
    .await;
    assert_eq!(
        state.oauth_forms.lock().unwrap().len(),
        1,
        "spawned proactive refresh must honor simulated future `now` inside leeway"
    );
    assert_eq!(
        token_store
            .get_token(&org, &planner)
            .await
            .unwrap()
            .unwrap()
            .access_token
            .expose(),
        "lin_oauth_r4_future_clock_refreshed"
    );
}

#[tokio::test]
async fn round5_multi_leader_coalescing_superseded_guard_and_envelope_precedence() {
    let (base_url, state) = spawn_mock_linear_server().await;
    let cfg = mock_config(&base_url);
    let identity_store = Arc::new(InMemoryLinearIdentityStore::new());
    let registry = LinearIdentityRegistry::new(identity_store);
    let token_store = Arc::new(InMemoryLinearAgentTokenStore::new());
    let oauth_client = Arc::new(LinearOAuthClient::new(cfg.clone()).unwrap());
    let graphql_client = Arc::new(ReqwestLinearAgentGraphqlClient::new(cfg.clone()).unwrap());
    let availability = Arc::new(InMemoryAgentAvailabilityProvider::new());

    let org = OrgId::new("org_demo").unwrap();
    let planner = AgentId::new("agent_planner").unwrap();

    registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org.clone(),
            agent_id: planner.clone(),
            eligibility: AgentIdentityEligibility::addressable(),
            linear_app_id: "app-planner".into(),
            linear_actor_id: "lin-actor-planner".into(),
            oauth_client_id: "client-planner".into(),
            mention_handle: "planner".into(),
            oauth_scopes: vec!["read".into(), "write".into()],
            enabled: true,
        })
        .await
        .unwrap();
    token_store
        .put_token(
            &org,
            &planner,
            LinearAgentToken::new(
                OAuthSecret::new_bearer_token("lin_oauth_planner_token"),
                None,
                vec!["read".into(), "write".into()],
                Some(Utc::now() + ChronoDuration::hours(1)),
                Utc::now(),
            ),
        )
        .await
        .unwrap();

    let ack_svc = AgentSessionAckService::new(
        cfg,
        registry,
        token_store,
        oauth_client,
        graphql_client,
        availability,
    )
    .unwrap();

    let make_session_evt =
        |session_id: &str, dedupe: &str, action: &str, prompt: Option<&str>, ts| {
            NormalizedLinearEvent {
                dedupe_key: dedupe.into(),
                resource: ResourceKind::AgentSession,
                action: action.into(),
                entity_id: session_id.into(),
                created_at: Some(ts),
                updated_at: ts,
                has_server_timestamp: true,
                has_updated_at: true,
                observed_at: ts,
                source: EventSource::Subscription,
                field_shape: vec!["id".into()],
                issue: None,
                comment: None,
                agent_session: Some(LinearAgentSessionEventSnapshot {
                    issue_id: Some("lin-issue-1".into()),
                    app_user_id: Some("lin-actor-planner".into()),
                    actor_id: None,
                    status: Some("active".into()),
                    prompt_body: prompt.map(str::to_string),
                    assignee_id: None,
                    delegate_id: None,
                }),
            }
        };

    // 1. Multi-leader `in_flight_prompts` (deterministic gate-synchronized): hold BOTH `U1`
    //    (`update`, t1) and `P2` (`prompted`, t2 != t1) in flight simultaneously so
    //    `in_flight_prompts` holds a 2-element `Vec` `[U1, P2]`, then launch trailing twin `P1`
    //    (`prompted`, t1) and verify it scans the 2-element `Vec`, coalesces onto `U1`, and stays
    //    waiting even after `P2` finishes and removes only itself.
    let (u1_entered, u1_release) = state.enqueue_graphql_gate();
    let (p2_entered, p2_release) = state.enqueue_graphql_gate();
    let t1 = Utc::now();
    let t2 = t1 + ChronoDuration::seconds(2);
    let u1 = make_session_evt("as-multi-leader", "k-ml-u1", "update", Some("retry"), t1);
    let p2 = make_session_evt("as-multi-leader", "k-ml-p2", "prompted", Some("retry"), t2);
    let p1 = make_session_evt("as-multi-leader", "k-ml-p1", "prompted", Some("retry"), t1);

    let su1 = ack_svc.clone();
    let ou1 = org.clone();
    let u1_task = tokio::spawn(async move { su1.handle_event(&ou1, &u1).await });
    u1_entered.await.unwrap();

    let sp2 = ack_svc.clone();
    let op2 = org.clone();
    let p2_task = tokio::spawn(async move { sp2.handle_event(&op2, &p2).await });
    p2_entered.await.unwrap();

    // Both `U1` and `P2` are now deterministically pinned in flight (`leaders.len() == 2`).
    let sp1 = ack_svc.clone();
    let op1 = org.clone();
    let p1_task = tokio::spawn(async move { sp1.handle_event(&op1, &p1).await });
    // Deterministically wait until `P1` has entered `WaitForLeader` while both leaders are in flight.
    wait_until_waiter_registered(&ack_svc, &org, "as-multi-leader", 1).await;
    assert_eq!(
        state.graphql_requests.lock().unwrap().len(),
        2,
        "P1(t1) must coalesce onto U1(t1) while [U1, P2] are both in flight"
    );

    // Finish `P2` first and verify `P1` is still waiting on `U1` (proving `P2` removed only itself).
    p2_release.send(None).unwrap();
    assert!(matches!(
        p2_task.await.unwrap().unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    assert_eq!(ack_svc.in_flight_waiter_count(&org, "as-multi-leader"), 1);
    assert!(!p1_task.is_finished());

    // Now release `U1` and assert `U1` acked while `P1` suppressed cleanly.
    u1_release.send(None).unwrap();
    assert!(matches!(
        u1_task.await.unwrap().unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    assert!(
        matches!(
            p1_task.await.unwrap().unwrap(),
            AgentSessionAckOutcome::DuplicateSuppressed { .. }
        ),
        "trailing twin P1(t1) must still coalesce onto in-flight U1(t1) even after P2(t2) joined"
    );
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 2);

    // 2. Superseded-leader guard (committed `B#2`, deterministic): pin `A#1` in flight, complete
    //    `B#2`, then send `A#3` (`update` fallback) while `A#1` is STILL pinned. `A#3` MUST NOT
    //    coalesce onto stale `A#1` and must ack independently.
    state.graphql_requests.lock().unwrap().clear();
    let (a1_entered, a1_release) = state.enqueue_graphql_gate();
    let t_sup = Utc::now();
    let a1 = make_session_evt(
        "as-superseded",
        "k-sup-a1",
        "prompted",
        Some("retry"),
        t_sup,
    );
    let b2 = make_session_evt(
        "as-superseded",
        "k-sup-b2",
        "prompted",
        Some("continue"),
        t_sup + ChronoDuration::seconds(1),
    );
    let a3 = make_session_evt(
        "as-superseded",
        "k-sup-a3",
        "update",
        Some("retry"),
        t_sup + ChronoDuration::seconds(2),
    );
    let sa1 = ack_svc.clone();
    let oa1 = org.clone();
    let a1_task = tokio::spawn(async move { sa1.handle_event(&oa1, &a1).await });
    a1_entered.await.unwrap();

    assert!(matches!(
        ack_svc.handle_event(&org, &b2).await.unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    assert!(
        matches!(
            ack_svc.handle_event(&org, &a3).await.unwrap(),
            AgentSessionAckOutcome::Acked(_)
        ),
        "update fallback A#3 after B#2 committed must NOT coalesce onto superseded in-flight A#1"
    );
    a1_release.send(None).unwrap();
    assert!(matches!(
        a1_task.await.unwrap().unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 3);

    // 3. Delayed trailing dual-stream twin after `latest_prompts` has advanced to a newer turn:
    //    `U1(deploy, t1)` commits, `P2(ship, t2)` commits and advances `latest_prompts`, then
    //    delayed `P1(deploy, t1)` arrives — STILL suppressed via `completed_update_twins`.
    state.graphql_requests.lock().unwrap().clear();
    let td1 = Utc::now();
    let td2 = td1 + ChronoDuration::seconds(3);
    let du1 = make_session_evt("as-delayed-twin", "k-dt-u1", "update", Some("deploy"), td1);
    let dp2 = make_session_evt("as-delayed-twin", "k-dt-p2", "prompted", Some("ship"), td2);
    let dp1 = make_session_evt(
        "as-delayed-twin",
        "k-dt-p1",
        "prompted",
        Some("deploy"),
        td1,
    );
    assert!(matches!(
        ack_svc.handle_event(&org, &du1).await.unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    assert!(matches!(
        ack_svc.handle_event(&org, &dp2).await.unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    assert!(
        matches!(
            ack_svc.handle_event(&org, &dp1).await.unwrap(),
            AgentSessionAckOutcome::DuplicateSuppressed { .. }
        ),
        "delayed trailing prompted twin P1(t1) must still suppress after latest_prompts advanced"
    );
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 2);

    // 4. Envelope-over-entity precedence: an explicit envelope prompt (`promptContext` or
    //    `agentActivity.content.type == "prompt"`) MUST NOT be vetoed by a stale non-`prompt`
    //    `agentActivity` sitting on the nested `data` entity node.
    let now = Utc::now();
    let env_over_stale_node = json!({
        "data": {
            "agentSessionEvent": {
                "action": "prompted",
                "type": "AgentSession",
                "promptContext": "Fresh prompt on envelope",
                "data": {
                    "id": "as-env-precedence",
                    "createdAt": now.to_rfc3339(),
                    "updatedAt": now.to_rfc3339(),
                    "status": "active",
                    "appUser": { "id": "lin-actor-planner" },
                    "agentActivity": {
                        "content": {
                            "type": "thought",
                            "body": "Stale agent thought on entity node"
                        }
                    },
                    "comment": { "body": "Initial comment" }
                }
            }
        }
    });
    let extracted = extract_subscription_events("sub-env-prec", &env_over_stale_node, now);
    assert_eq!(
        extracted[0]
            .agent_session
            .as_ref()
            .and_then(|s| s.prompt_body.as_deref()),
        Some("Fresh prompt on envelope"),
        "stale non-prompt activity on entity node must not veto explicit envelope prompt"
    );
}

#[tokio::test]
async fn round6_symmetric_twins_admitted_watermark_and_missing_updated_at_guard() {
    let (base_url, state) = spawn_mock_linear_server().await;
    let cfg = mock_config(&base_url);
    let identity_store = Arc::new(InMemoryLinearIdentityStore::new());
    let registry = LinearIdentityRegistry::new(identity_store);
    let token_store = Arc::new(InMemoryLinearAgentTokenStore::new());
    let oauth_client = Arc::new(LinearOAuthClient::new(cfg.clone()).unwrap());
    let graphql_client = Arc::new(ReqwestLinearAgentGraphqlClient::new(cfg.clone()).unwrap());
    let availability = Arc::new(InMemoryAgentAvailabilityProvider::new());

    let org = OrgId::new("org_demo").unwrap();
    let planner = AgentId::new("agent_planner").unwrap();

    registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org.clone(),
            agent_id: planner.clone(),
            eligibility: AgentIdentityEligibility::addressable(),
            linear_app_id: "app-planner".into(),
            linear_actor_id: "lin-actor-planner".into(),
            oauth_client_id: "client-planner".into(),
            mention_handle: "planner".into(),
            oauth_scopes: vec!["read".into(), "write".into()],
            enabled: true,
        })
        .await
        .unwrap();
    token_store
        .put_token(
            &org,
            &planner,
            LinearAgentToken::new(
                OAuthSecret::new_bearer_token("lin_oauth_planner_token"),
                None,
                vec!["read".into(), "write".into()],
                Some(Utc::now() + ChronoDuration::hours(1)),
                Utc::now(),
            ),
        )
        .await
        .unwrap();

    let ack_svc = AgentSessionAckService::new(
        cfg,
        registry,
        token_store,
        oauth_client,
        graphql_client,
        availability,
    )
    .unwrap();

    let make_session_evt =
        |session_id: &str, dedupe: &str, action: &str, prompt: &str, ts, has_updated_at: bool| {
            NormalizedLinearEvent {
                dedupe_key: dedupe.into(),
                resource: ResourceKind::AgentSession,
                action: action.into(),
                entity_id: session_id.into(),
                created_at: Some(ts),
                updated_at: ts,
                has_server_timestamp: true,
                has_updated_at,
                observed_at: ts,
                source: EventSource::Subscription,
                field_shape: vec!["id".into()],
                issue: None,
                comment: None,
                agent_session: Some(LinearAgentSessionEventSnapshot {
                    issue_id: Some("lin-issue-1".into()),
                    app_user_id: Some("lin-actor-planner".into()),
                    actor_id: None,
                    status: Some("active".into()),
                    prompt_body: Some(prompt.into()),
                    assignee_id: None,
                    delegate_id: None,
                }),
            }
        };

    // 1. In-flight newer turn `B#2` (not yet committed) still advances `highest_admitted_leader_id`,
    //    preventing `A#3` (`update` fallback) from collapsing onto older in-flight `A#1`.
    let (a1_entered, a1_release) = state.enqueue_graphql_gate();
    let (b2_entered, b2_release) = state.enqueue_graphql_gate();
    let t0 = Utc::now();
    let a1 = make_session_evt("as-r6-inflight-b", "k-r6-a1", "prompted", "retry", t0, true);
    let b2 = make_session_evt(
        "as-r6-inflight-b",
        "k-r6-b2",
        "prompted",
        "continue",
        t0 + ChronoDuration::seconds(1),
        true,
    );
    let a3 = make_session_evt(
        "as-r6-inflight-b",
        "k-r6-a3",
        "update",
        "retry",
        t0 + ChronoDuration::seconds(2),
        true,
    );

    let sa1 = ack_svc.clone();
    let oa1 = org.clone();
    let a1_task = tokio::spawn(async move { sa1.handle_event(&oa1, &a1).await });
    a1_entered.await.unwrap();

    let sb2 = ack_svc.clone();
    let ob2 = org.clone();
    let b2_task = tokio::spawn(async move { sb2.handle_event(&ob2, &b2).await });
    b2_entered.await.unwrap();

    // Both `A#1` and `B#2` are pinned in flight (`latest_committed` is still `None`).
    assert!(
        matches!(
            ack_svc.handle_event(&org, &a3).await.unwrap(),
            AgentSessionAckOutcome::Acked(_)
        ),
        "A#3 update fallback must NOT coalesce onto A#1 while newer B#2 is admitted in flight"
    );
    b2_release.send(None).unwrap();
    a1_release.send(None).unwrap();
    assert!(matches!(
        b2_task.await.unwrap().unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    assert!(matches!(
        a1_task.await.unwrap().unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 3);

    // 2. Failed newer same-prompt leader `P2(t2)` leaves `highest_admitted_leader_id == 2` so a
    //    retry `U2(t2)` does NOT collapse onto older in-flight `P1(t1)`.
    state.graphql_requests.lock().unwrap().clear();
    let (p1_entered, p1_release) = state.enqueue_graphql_gate();
    let (p2_entered, p2_release) = state.enqueue_graphql_gate();
    let tf = Utc::now();
    let p1 = make_session_evt("as-r6-failed-p2", "k-r6-p1", "prompted", "retry", tf, true);
    let p2 = make_session_evt(
        "as-r6-failed-p2",
        "k-r6-p2",
        "prompted",
        "retry",
        tf + ChronoDuration::seconds(1),
        true,
    );
    let u2 = make_session_evt(
        "as-r6-failed-p2",
        "k-r6-u2",
        "update",
        "retry",
        tf + ChronoDuration::seconds(1),
        true,
    );

    let sp1 = ack_svc.clone();
    let op1 = org.clone();
    let p1_task = tokio::spawn(async move { sp1.handle_event(&op1, &p1).await });
    p1_entered.await.unwrap();

    let sp2 = ack_svc.clone();
    let op2 = org.clone();
    let p2_task = tokio::spawn(async move { sp2.handle_event(&op2, &p2).await });
    p2_entered.await.unwrap();

    // Fail `P2` so it drops out of `in_flight_prompts` while `P1` stays pinned.
    p2_release
        .send(Some((
            StatusCode::INTERNAL_SERVER_ERROR,
            "transient graphql failure".into(),
        )))
        .unwrap();
    assert!(p2_task.await.unwrap().is_err());

    assert!(
        matches!(
            ack_svc.handle_event(&org, &u2).await.unwrap(),
            AgentSessionAckOutcome::Acked(_)
        ),
        "U2(t2) after failed P2(t2) must NOT coalesce onto older in-flight P1(t1)"
    );
    p1_release.send(None).unwrap();
    assert!(matches!(
        p1_task.await.unwrap().unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 3);

    // 3. Exact-twin precedence for delayed `U_A(t1)` while `A#1(t1)` is still in flight AFTER
    //    `B#2` commits: `U_A(t1)` MUST coalesce onto `A#1(t1)`, send no duplicate ack, and keep
    //    `latest_prompts` on `B#2`.
    state.graphql_requests.lock().unwrap().clear();
    let (ta1_entered, ta1_release) = state.enqueue_graphql_gate();
    let tt = Utc::now();
    let ta1 = make_session_evt(
        "as-r6-exact-twin",
        "k-r6-ta1",
        "prompted",
        "retry",
        tt,
        true,
    );
    let tb2 = make_session_evt(
        "as-r6-exact-twin",
        "k-r6-tb2",
        "prompted",
        "continue",
        tt + ChronoDuration::seconds(1),
        true,
    );
    let ua_twin = make_session_evt("as-r6-exact-twin", "k-r6-ua", "update", "retry", tt, true);

    let sta1 = ack_svc.clone();
    let ota1 = org.clone();
    let ta1_task = tokio::spawn(async move { sta1.handle_event(&ota1, &ta1).await });
    ta1_entered.await.unwrap();

    assert!(matches!(
        ack_svc.handle_event(&org, &tb2).await.unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    let sua = ack_svc.clone();
    let oua = org.clone();
    let ua_task = tokio::spawn(async move { sua.handle_event(&oua, &ua_twin).await });
    wait_until_waiter_registered(&ack_svc, &org, "as-r6-exact-twin", 1).await;
    assert_eq!(
        state.graphql_requests.lock().unwrap().len(),
        2,
        "exact twin U_A(t1) must coalesce onto still-in-flight A#1(t1) even after B#2 committed"
    );
    assert!(
        !ua_task.is_finished(),
        "exact twin U_A(t1) must wait on in-flight A#1(t1) rather than returning early as stale"
    );

    ta1_release.send(None).unwrap();
    assert!(matches!(
        ta1_task.await.unwrap().unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    assert!(matches!(
        ua_task.await.unwrap().unwrap(),
        AgentSessionAckOutcome::DuplicateSuppressed { .. }
    ));
    // Verify `latest_prompts` still points to `continue` (not reverted to `retry`).
    let echo_continue = make_session_evt(
        "as-r6-exact-twin",
        "k-r6-echo-b2",
        "update",
        "continue",
        tt + ChronoDuration::seconds(3),
        true,
    );
    assert!(matches!(
        ack_svc.handle_event(&org, &echo_continue).await.unwrap(),
        AgentSessionAckOutcome::DuplicateSuppressed { .. }
    ));
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 2);

    // 4. Symmetric `completed_prompt_twins`: `P1(deploy, t1)` commits, `P2(ship, t2)` commits and
    //    advances `latest_prompts`, then delayed `U1(deploy, t1)` arrives — suppressed without
    //    double-acking or reverting `latest_prompts`.
    state.graphql_requests.lock().unwrap().clear();
    let ts1 = Utc::now();
    let ts2 = ts1 + ChronoDuration::seconds(2);
    let sp_1 = make_session_evt("as-r6-sym", "k-r6-sp1", "prompted", "deploy", ts1, true);
    let sp_2 = make_session_evt("as-r6-sym", "k-r6-sp2", "prompted", "ship", ts2, true);
    let su_1 = make_session_evt("as-r6-sym", "k-r6-su1", "update", "deploy", ts1, true);
    let su_ship_echo = make_session_evt(
        "as-r6-sym",
        "k-r6-su2-echo",
        "update",
        "ship",
        ts2 + ChronoDuration::seconds(1),
        true,
    );
    assert!(matches!(
        ack_svc.handle_event(&org, &sp_1).await.unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    assert!(matches!(
        ack_svc.handle_event(&org, &sp_2).await.unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    assert!(
        matches!(
            ack_svc.handle_event(&org, &su_1).await.unwrap(),
            AgentSessionAckOutcome::DuplicateSuppressed { .. }
        ),
        "delayed update twin U1(t1) after P1(t1) and P2(t2) must suppress via completed_prompt_twins"
    );
    assert!(
        matches!(
            ack_svc.handle_event(&org, &su_ship_echo).await.unwrap(),
            AgentSessionAckOutcome::DuplicateSuppressed { .. }
        ),
        "latest_prompts must remain on `ship` after suppressing delayed U1"
    );
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 2);

    // 5. Missing `updatedAt` (`has_updated_at == false`, falling back to immutable `createdAt`):
    //    must NOT poison twin caches or falsely coalesce in-flight `prompted` turns on `A -> B -> A`.
    state.graphql_requests.lock().unwrap().clear();
    let t_static = Utc::now();
    let nu1 = make_session_evt(
        "as-r6-no-upd",
        "k-r6-nu1",
        "update",
        "retry",
        t_static,
        false,
    );
    let np2 = make_session_evt(
        "as-r6-no-upd",
        "k-r6-np2",
        "prompted",
        "continue",
        t_static,
        false,
    );
    let np3 = make_session_evt(
        "as-r6-no-upd",
        "k-r6-np3",
        "prompted",
        "retry",
        t_static,
        false,
    );
    assert!(matches!(
        ack_svc.handle_event(&org, &nu1).await.unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    assert!(matches!(
        ack_svc.handle_event(&org, &np2).await.unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    assert!(
        matches!(
            ack_svc.handle_event(&org, &np3).await.unwrap(),
            AgentSessionAckOutcome::Acked(_)
        ),
        "missing updatedAt fallback to static createdAt must not falsely suppress A -> B -> A"
    );
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 3);

    // Also verify in-flight non-authoritative `updatedAt` does not falsely coalesce `P2` onto `U1`.
    state.graphql_requests.lock().unwrap().clear();
    let (nu_in_entered, nu_in_release) = state.enqueue_graphql_gate();
    let nu_in = make_session_evt(
        "as-r6-no-upd-inflight",
        "k-r6-nui1",
        "update",
        "retry",
        t_static,
        false,
    );
    let np_in = make_session_evt(
        "as-r6-no-upd-inflight",
        "k-r6-npi2",
        "prompted",
        "retry",
        t_static,
        false,
    );
    let snu = ack_svc.clone();
    let onu = org.clone();
    let nu_task = tokio::spawn(async move { snu.handle_event(&onu, &nu_in).await });
    nu_in_entered.await.unwrap();

    assert!(
        matches!(
            ack_svc.handle_event(&org, &np_in).await.unwrap(),
            AgentSessionAckOutcome::Acked(_)
        ),
        "prompted with has_updated_at=false must not coalesce onto in-flight update with static createdAt"
    );
    nu_in_release.send(None).unwrap();
    assert!(matches!(
        nu_task.await.unwrap().unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn round7_superseded_commit_clearing_fail_closed_eviction_and_stale_update_guard() {
    let (base_url, state) = spawn_mock_linear_server().await;
    let cfg = mock_config(&base_url);
    let identity_store = Arc::new(InMemoryLinearIdentityStore::new());
    let registry = LinearIdentityRegistry::new(identity_store);
    let token_store = Arc::new(InMemoryLinearAgentTokenStore::new());
    let oauth_client = Arc::new(LinearOAuthClient::new(cfg.clone()).unwrap());
    let graphql_client = Arc::new(ReqwestLinearAgentGraphqlClient::new(cfg.clone()).unwrap());
    let availability = Arc::new(InMemoryAgentAvailabilityProvider::new());

    let org = OrgId::new("org_demo").unwrap();
    let planner = AgentId::new("agent_planner").unwrap();

    registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org.clone(),
            agent_id: planner.clone(),
            eligibility: AgentIdentityEligibility::addressable(),
            linear_app_id: "app-planner".into(),
            linear_actor_id: "lin-actor-planner".into(),
            oauth_client_id: "client-planner".into(),
            mention_handle: "planner".into(),
            oauth_scopes: vec!["read".into(), "write".into()],
            enabled: true,
        })
        .await
        .unwrap();
    token_store
        .put_token(
            &org,
            &planner,
            LinearAgentToken::new(
                OAuthSecret::new_bearer_token("lin_oauth_planner_token"),
                None,
                vec!["read".into(), "write".into()],
                Some(Utc::now() + ChronoDuration::hours(1)),
                Utc::now(),
            ),
        )
        .await
        .unwrap();

    let ack_svc = AgentSessionAckService::new(
        cfg.clone(),
        registry.clone(),
        token_store.clone(),
        oauth_client.clone(),
        graphql_client.clone(),
        availability.clone(),
    )
    .unwrap();

    let make_session_evt =
        |session_id: &str, dedupe: &str, action: &str, prompt: &str, ts| NormalizedLinearEvent {
            dedupe_key: dedupe.into(),
            resource: ResourceKind::AgentSession,
            action: action.into(),
            entity_id: session_id.into(),
            created_at: Some(ts),
            updated_at: ts,
            has_server_timestamp: true,
            has_updated_at: true,
            observed_at: ts,
            source: EventSource::Subscription,
            field_shape: vec!["id".into()],
            issue: None,
            comment: None,
            agent_session: Some(LinearAgentSessionEventSnapshot {
                issue_id: Some("lin-issue-1".into()),
                app_user_id: Some("lin-actor-planner".into()),
                actor_id: None,
                status: Some("active".into()),
                prompt_body: Some(prompt.into()),
                assignee_id: None,
                delegate_id: None,
            }),
        };

    // 1. Same-prompt Turn 2 twin/failure race: `P1("retry", t1)` commits, then `P2("retry", t2)`
    //    is admitted in flight. Its dual-stream twin `U2("retry", t2)` MUST NOT be falsely
    //    suppressed against stale `P1` in `matches_update_echo` — it must coalesce onto `P2` and
    //    take over cleanly when `P2` fails.
    let t1 = Utc::now();
    let t2 = t1 + ChronoDuration::seconds(1);
    let p1 = make_session_evt("as-r7-turn2", "k-r7-p1", "prompted", "retry", t1);
    assert!(matches!(
        ack_svc.handle_event(&org, &p1).await.unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));

    let (p2_entered, p2_release) = state.enqueue_graphql_gate();
    let p2 = make_session_evt("as-r7-turn2", "k-r7-p2", "prompted", "retry", t2);
    let u2 = make_session_evt("as-r7-turn2", "k-r7-u2", "update", "retry", t2);

    let sp2 = ack_svc.clone();
    let op2 = org.clone();
    let p2_task = tokio::spawn(async move { sp2.handle_event(&op2, &p2).await });
    p2_entered.await.unwrap();

    // Launch `U2` while `P2` is in flight: it coalesces onto `P2` (no 3rd RPC yet).
    let su2 = ack_svc.clone();
    let ou2 = org.clone();
    let u2_task = tokio::spawn(async move { su2.handle_event(&ou2, &u2).await });
    wait_until_waiter_registered(&ack_svc, &org, "as-r7-turn2", 1).await;
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 2);
    assert!(!u2_task.is_finished());

    // Fail `P2` — `U2` MUST wake up, NOT hit stale `P1`, and ack Turn 2!
    p2_release
        .send(Some((
            StatusCode::INTERNAL_SERVER_ERROR,
            "turn 2 transient failure".into(),
        )))
        .unwrap();
    assert!(p2_task.await.unwrap().is_err());
    assert!(
        matches!(
            u2_task.await.unwrap().unwrap(),
            AgentSessionAckOutcome::Acked(_)
        ),
        "U2(t2) must take over and ack Turn 2 after P2 fails instead of hitting stale P1"
    );
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 3);

    // 2. `A#1` committed -> `B#2` admitted & failed -> `A#3` (`update` fallback) MUST NOT be
    //    suppressed against stale `A#1`. Also verify out-of-order `A#1` committing AFTER `B#2`
    //    failed does not install stale `A#1` into `latest_committed`.
    state.graphql_requests.lock().unwrap().clear();
    let ta1 = Utc::now();
    let tb2 = ta1 + ChronoDuration::seconds(1);
    let ta3 = ta1 + ChronoDuration::seconds(2);
    let (a1_entered, a1_release) = state.enqueue_graphql_gate();
    let (b2_entered, b2_release) = state.enqueue_graphql_gate();
    let evt_a1 = make_session_evt("as-r7-aba-fail", "k-r7-a1", "prompted", "retry", ta1);
    let evt_b2 = make_session_evt("as-r7-aba-fail", "k-r7-b2", "prompted", "continue", tb2);
    let evt_a3 = make_session_evt("as-r7-aba-fail", "k-r7-a3", "update", "retry", ta3);

    let sa1 = ack_svc.clone();
    let oa1 = org.clone();
    let a1_task = tokio::spawn(async move { sa1.handle_event(&oa1, &evt_a1).await });
    a1_entered.await.unwrap();

    let sb2 = ack_svc.clone();
    let ob2 = org.clone();
    let b2_task = tokio::spawn(async move { sb2.handle_event(&ob2, &evt_b2).await });
    b2_entered.await.unwrap();

    b2_release
        .send(Some((
            StatusCode::INTERNAL_SERVER_ERROR,
            "b2 failure".into(),
        )))
        .unwrap();
    assert!(b2_task.await.unwrap().is_err());

    // Now `A#1` commits AFTER `B#2` was admitted and failed; `A#1` must NOT install into
    // `latest_committed`.
    a1_release.send(None).unwrap();
    assert!(matches!(
        a1_task.await.unwrap().unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));

    assert!(
        matches!(
            ack_svc.handle_event(&org, &evt_a3).await.unwrap(),
            AgentSessionAckOutcome::Acked(_)
        ),
        "A#3 update fallback must ack cleanly after out-of-order A#1 committed behind failed B#2"
    );
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 3);

    // 3. Evicted watermark (`ack_dedupe_capacity = 1`) fails closed on non-exact fallback
    //    coalescing: `A#1` pinned in flight on session A, session B evicts session A's watermark
    //    from `latest_prompts`, and `A#3` (`update` fallback) MUST NOT collapse onto `A#1`.
    state.graphql_requests.lock().unwrap().clear();
    let mut small_cfg = cfg;
    small_cfg.ack_dedupe_capacity = 1;
    let small_ack_svc = AgentSessionAckService::new(
        small_cfg,
        registry,
        token_store,
        oauth_client,
        graphql_client,
        availability,
    )
    .unwrap();

    let (ev_a1_entered, ev_a1_release) = state.enqueue_graphql_gate();
    let te1 = Utc::now();
    let te2 = te1 + ChronoDuration::seconds(1);
    let te3 = te1 + ChronoDuration::seconds(2);
    let ev_a1 = make_session_evt("as-r7-evict-a", "k-ev-a1", "prompted", "retry", te1);
    let ev_other = make_session_evt("as-r7-evict-b", "k-ev-other", "prompted", "other", te2);
    let ev_a3 = make_session_evt("as-r7-evict-a", "k-ev-a3", "update", "retry", te3);

    let sev_a1 = small_ack_svc.clone();
    let oev_a1 = org.clone();
    let ev_a1_task = tokio::spawn(async move { sev_a1.handle_event(&oev_a1, &ev_a1).await });
    ev_a1_entered.await.unwrap();

    // Completing another session evicts `as-r7-evict-a` from `latest_prompts` (capacity = 1).
    assert!(matches!(
        small_ack_svc.handle_event(&org, &ev_other).await.unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));

    // With session A's watermark evicted, non-exact `A#3` MUST fail closed and ack independently.
    assert!(
        matches!(
            small_ack_svc.handle_event(&org, &ev_a3).await.unwrap(),
            AgentSessionAckOutcome::Acked(_)
        ),
        "missing/evicted watermark must fail closed instead of coalescing onto in-flight A#1"
    );
    ev_a1_release.send(None).unwrap();
    assert!(matches!(
        ev_a1_task.await.unwrap().unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 3);

    // 4. Stale out-of-order `update` status echo (`T0 + 100ms < T0 + 200ms`): `A("retry", T0)`
    //    is in flight, `B("continue", T0 + 200ms)` commits, then delayed status echo
    //    `U_A_echo("retry", T0 + 100ms)` arrives. It MUST be suppressed as stale without sending a
    //    duplicate ack or clobbering `latest_committed` (`B`).
    state.graphql_requests.lock().unwrap().clear();
    let (st_a_entered, st_a_release) = state.enqueue_graphql_gate();
    let t_base = Utc::now();
    let st_a = make_session_evt("as-r7-stale-echo", "k-st-a", "prompted", "retry", t_base);
    let st_b = make_session_evt(
        "as-r7-stale-echo",
        "k-st-b",
        "prompted",
        "continue",
        t_base + ChronoDuration::milliseconds(200),
    );
    let st_a_echo = make_session_evt(
        "as-r7-stale-echo",
        "k-st-a-echo",
        "update",
        "retry",
        t_base + ChronoDuration::milliseconds(100),
    );
    let st_b_echo = make_session_evt(
        "as-r7-stale-echo",
        "k-st-b-echo",
        "update",
        "continue",
        t_base + ChronoDuration::milliseconds(300),
    );

    let sst_a = ack_svc.clone();
    let ost_a = org.clone();
    let st_a_task = tokio::spawn(async move { sst_a.handle_event(&ost_a, &st_a).await });
    st_a_entered.await.unwrap();

    assert!(matches!(
        ack_svc.handle_event(&org, &st_b).await.unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    assert!(
        matches!(
            ack_svc.handle_event(&org, &st_a_echo).await.unwrap(),
            AgentSessionAckOutcome::DuplicateSuppressed { .. }
        ),
        "delayed update status echo (T0+100ms < T0+200ms) must be suppressed as stale"
    );
    assert!(
        matches!(
            ack_svc.handle_event(&org, &st_b_echo).await.unwrap(),
            AgentSessionAckOutcome::DuplicateSuppressed { .. }
        ),
        "latest_committed must stay on B after suppressing stale status echo of A"
    );
    st_a_release.send(None).unwrap();
    assert!(matches!(
        st_a_task.await.unwrap().unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn round8_exact_twin_failure_takeover_and_out_of_order_leader_isolation() {
    let (base_url, state) = spawn_mock_linear_server().await;
    let cfg = mock_config(&base_url);
    let identity_store = Arc::new(InMemoryLinearIdentityStore::new());
    let registry = LinearIdentityRegistry::new(identity_store);
    let token_store = Arc::new(InMemoryLinearAgentTokenStore::new());
    let oauth_client = Arc::new(LinearOAuthClient::new(cfg.clone()).unwrap());
    let graphql_client = Arc::new(ReqwestLinearAgentGraphqlClient::new(cfg.clone()).unwrap());
    let availability = Arc::new(InMemoryAgentAvailabilityProvider::new());

    let org = OrgId::new("org_demo").unwrap();
    let planner = AgentId::new("agent_planner").unwrap();

    registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org.clone(),
            agent_id: planner.clone(),
            eligibility: AgentIdentityEligibility::addressable(),
            linear_app_id: "app-planner".into(),
            linear_actor_id: "lin-actor-planner".into(),
            oauth_client_id: "client-planner".into(),
            mention_handle: "planner".into(),
            oauth_scopes: vec!["read".into(), "write".into()],
            enabled: true,
        })
        .await
        .unwrap();
    token_store
        .put_token(
            &org,
            &planner,
            LinearAgentToken::new(
                OAuthSecret::new_bearer_token("lin_oauth_planner_token"),
                None,
                vec!["read".into(), "write".into()],
                Some(Utc::now() + ChronoDuration::hours(1)),
                Utc::now(),
            ),
        )
        .await
        .unwrap();

    let ack_svc = AgentSessionAckService::new(
        cfg,
        registry,
        token_store,
        oauth_client,
        graphql_client,
        availability,
    )
    .unwrap();

    let make_session_evt =
        |session_id: &str, dedupe: &str, action: &str, prompt: &str, ts| NormalizedLinearEvent {
            dedupe_key: dedupe.into(),
            resource: ResourceKind::AgentSession,
            action: action.into(),
            entity_id: session_id.into(),
            created_at: Some(ts),
            updated_at: ts,
            has_server_timestamp: true,
            has_updated_at: true,
            observed_at: ts,
            source: EventSource::Subscription,
            field_shape: vec!["id".into()],
            issue: None,
            comment: None,
            agent_session: Some(LinearAgentSessionEventSnapshot {
                issue_id: Some("lin-issue-1".into()),
                app_user_id: Some("lin-actor-planner".into()),
                actor_id: None,
                status: Some("active".into()),
                prompt_body: Some(prompt.into()),
                assignee_id: None,
                delegate_id: None,
            }),
        };

    // 1. Exact-twin failure takeover after newer turn commits: `P1("retry", t1)` is pinned in
    //    flight, `P2("continue", t2)` commits (`highest_authoritative_updated_at = t2`), then
    //    exact twin `U1("retry", t1)` arrives. `U1` MUST wait on `P1` rather than returning early
    //    as stale, and when `P1` fails transiently, `U1` MUST take over and ack Turn 1 without
    //    clobbering `latest_committed` (`P2`).
    let (p1_entered, p1_release) = state.enqueue_graphql_gate();
    let t1 = Utc::now();
    let t2 = t1 + ChronoDuration::seconds(1);
    let t3 = t1 + ChronoDuration::seconds(2);
    let p1 = make_session_evt("as-r8-takeover", "k-r8-p1", "prompted", "retry", t1);
    let p2 = make_session_evt("as-r8-takeover", "k-r8-p2", "prompted", "continue", t2);
    let u1 = make_session_evt("as-r8-takeover", "k-r8-u1", "update", "retry", t1);
    let echo_p2 = make_session_evt("as-r8-takeover", "k-r8-echo-p2", "update", "continue", t3);

    let sp1 = ack_svc.clone();
    let op1 = org.clone();
    let p1_task = tokio::spawn(async move { sp1.handle_event(&op1, &p1).await });
    p1_entered.await.unwrap();

    assert!(matches!(
        ack_svc.handle_event(&org, &p2).await.unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));

    let su1 = ack_svc.clone();
    let ou1 = org.clone();
    let u1_task = tokio::spawn(async move { su1.handle_event(&ou1, &u1).await });
    wait_until_waiter_registered(&ack_svc, &org, "as-r8-takeover", 1).await;
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 2);
    assert!(
        !u1_task.is_finished(),
        "exact twin U1(t1) must wait on in-flight P1(t1) instead of returning early as stale"
    );

    // Fail `P1` — `U1` must wake up with `exact_twin_takeover` and ack Turn 1 cleanly.
    p1_release
        .send(Some((
            StatusCode::INTERNAL_SERVER_ERROR,
            "p1 transient failure".into(),
        )))
        .unwrap();
    assert!(p1_task.await.unwrap().is_err());
    assert!(
        matches!(
            u1_task.await.unwrap().unwrap(),
            AgentSessionAckOutcome::Acked(_)
        ),
        "U1(t1) must take over and ack Turn 1 after in-flight exact twin P1(t1) fails"
    );
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 3);

    // `latest_committed` must STILL point to newer `P2("continue", t2)`.
    assert!(matches!(
        ack_svc.handle_event(&org, &echo_p2).await.unwrap(),
        AgentSessionAckOutcome::DuplicateSuppressed { .. }
    ));
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 3);

    // 2. Out-of-order older in-flight `prompted` leader must NOT swallow newer `update` turn:
    //    `B("continue", t2)` commits (`highest_admitted = 1, highest_ts = t2`), then out-of-order
    //    older `A_old("retry", t1 < t2)` acquires `leader_id = 2` (returning early from
    //    `record_admitted`), then Turn 3 `U3("retry", t3 > t2)` arrives while `A_old` is in flight.
    //    `U3` MUST NOT coalesce onto `A_old` and must ack independently.
    state.graphql_requests.lock().unwrap().clear();
    let to1 = Utc::now();
    let to2 = to1 + ChronoDuration::seconds(1);
    let to3 = to1 + ChronoDuration::seconds(2);
    let b_first = make_session_evt("as-r8-ooo-leader", "k-r8-b", "prompted", "continue", to2);
    assert!(matches!(
        ack_svc.handle_event(&org, &b_first).await.unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));

    let (a_old_entered, a_old_release) = state.enqueue_graphql_gate();
    let a_old = make_session_evt("as-r8-ooo-leader", "k-r8-a-old", "prompted", "retry", to1);
    let u3 = make_session_evt("as-r8-ooo-leader", "k-r8-u3", "update", "retry", to3);

    let sa_old = ack_svc.clone();
    let oa_old = org.clone();
    let a_old_task = tokio::spawn(async move { sa_old.handle_event(&oa_old, &a_old).await });
    a_old_entered.await.unwrap();

    assert!(
        matches!(
            ack_svc.handle_event(&org, &u3).await.unwrap(),
            AgentSessionAckOutcome::Acked(_)
        ),
        "newer U3(t3) must NOT coalesce onto out-of-order older in-flight A_old(t1)"
    );
    a_old_release.send(None).unwrap();
    assert!(matches!(
        a_old_task.await.unwrap().unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 3);

    // 3. When both `P_new("retry", t2)` and out-of-order `P_old("retry", t1 < t2)` are in flight
    //    simultaneously, a non-exact echo `U_echo("retry", t2 + 50ms)` MUST coalesce onto `P_new`
    //    (NOT stale `P_old`).
    state.graphql_requests.lock().unwrap().clear();
    let (p_new_entered, p_new_release) = state.enqueue_graphql_gate();
    let (p_old_entered, p_old_release) = state.enqueue_graphql_gate();
    let ts_old = Utc::now();
    let ts_new = ts_old + ChronoDuration::seconds(2);
    let ts_echo = ts_new + ChronoDuration::milliseconds(50);
    let p_new = make_session_evt("as-r8-dual-ooo", "k-r8-pnew", "prompted", "retry", ts_new);
    let p_old = make_session_evt("as-r8-dual-ooo", "k-r8-pold", "prompted", "retry", ts_old);
    let u_echo = make_session_evt("as-r8-dual-ooo", "k-r8-uecho", "update", "retry", ts_echo);

    let sp_new = ack_svc.clone();
    let op_new = org.clone();
    let p_new_task = tokio::spawn(async move { sp_new.handle_event(&op_new, &p_new).await });
    p_new_entered.await.unwrap();

    let sp_old = ack_svc.clone();
    let op_old = org.clone();
    let p_old_task = tokio::spawn(async move { sp_old.handle_event(&op_old, &p_old).await });
    p_old_entered.await.unwrap();

    let su_echo = ack_svc.clone();
    let ou_echo = org.clone();
    let u_echo_task = tokio::spawn(async move { su_echo.handle_event(&ou_echo, &u_echo).await });
    wait_until_waiter_registered(&ack_svc, &org, "as-r8-dual-ooo", 1).await;
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 2);

    // Release `P_old` first: `U_echo` MUST still be waiting on `P_new`, NOT finished with `P_old`.
    p_old_release.send(None).unwrap();
    assert!(matches!(
        p_old_task.await.unwrap().unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    tokio::task::yield_now().await;
    assert_eq!(ack_svc.in_flight_waiter_count(&org, "as-r8-dual-ooo"), 1);
    assert!(
        !u_echo_task.is_finished(),
        "U_echo(t2+50ms) must coalesce onto P_new(t2), not out-of-order P_old(t1)"
    );

    p_new_release.send(None).unwrap();
    assert!(matches!(
        p_new_task.await.unwrap().unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));
    assert!(matches!(
        u_echo_task.await.unwrap().unwrap(),
        AgentSessionAckOutcome::DuplicateSuppressed { .. }
    ));
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 2);
}

#[tokio::test]
async fn round9_shared_dedupe_key_and_sequential_failed_twin_retry() {
    let (base_url, state) = spawn_mock_linear_server().await;
    let cfg = mock_config(&base_url);
    let identity_store = Arc::new(InMemoryLinearIdentityStore::new());
    let registry = LinearIdentityRegistry::new(identity_store);
    let token_store = Arc::new(InMemoryLinearAgentTokenStore::new());
    let oauth_client = Arc::new(LinearOAuthClient::new(cfg.clone()).unwrap());
    let graphql_client = Arc::new(ReqwestLinearAgentGraphqlClient::new(cfg.clone()).unwrap());
    let availability = Arc::new(InMemoryAgentAvailabilityProvider::new());

    let org = OrgId::new("org_demo").unwrap();
    let planner = AgentId::new("agent_planner").unwrap();

    registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org.clone(),
            agent_id: planner.clone(),
            eligibility: AgentIdentityEligibility::addressable(),
            linear_app_id: "app-planner".into(),
            linear_actor_id: "lin-actor-planner".into(),
            oauth_client_id: "client-planner".into(),
            mention_handle: "planner".into(),
            oauth_scopes: vec!["read".into(), "write".into()],
            enabled: true,
        })
        .await
        .unwrap();
    token_store
        .put_token(
            &org,
            &planner,
            LinearAgentToken::new(
                OAuthSecret::new_bearer_token("lin_oauth_planner_token"),
                None,
                vec!["read".into(), "write".into()],
                Some(Utc::now() + ChronoDuration::hours(1)),
                Utc::now(),
            ),
        )
        .await
        .unwrap();

    let ack_svc = AgentSessionAckService::new(
        cfg,
        registry,
        token_store,
        oauth_client,
        graphql_client,
        availability,
    )
    .unwrap();

    let make_session_evt =
        |session_id: &str, dedupe: &str, action: &str, prompt: &str, ts| NormalizedLinearEvent {
            dedupe_key: dedupe.into(),
            resource: ResourceKind::AgentSession,
            action: action.into(),
            entity_id: session_id.into(),
            created_at: Some(ts),
            updated_at: ts,
            has_server_timestamp: true,
            has_updated_at: true,
            observed_at: ts,
            source: EventSource::Subscription,
            field_shape: vec!["id".into()],
            issue: None,
            comment: None,
            agent_session: Some(LinearAgentSessionEventSnapshot {
                issue_id: Some("lin-issue-1".into()),
                app_user_id: Some("lin-actor-planner".into()),
                actor_id: None,
                status: Some("active".into()),
                prompt_body: Some(prompt.into()),
                assignee_id: None,
                delegate_id: None,
            }),
        };

    // 1. `created` + `update` exact twins sharing the same canonical `dedupe_key` (`Step 2`):
    //    `C1("retry", t1)` is pinned in flight, `P2("continue", t2)` commits, `U1("retry", t1)`
    //    (same `dedupe_key`) hits Step 2 (`guard.in_flight.get(event_key)`). When `C1` fails
    //    transiently, `U1` MUST preserve `allow_stale_takeover: true`, take over, and ack Turn 1
    //    without clobbering `latest_committed` (`P2`).
    let (c1_entered, c1_release) = state.enqueue_graphql_gate();
    let t1 = Utc::now();
    let t2 = t1 + ChronoDuration::seconds(1);
    let t3 = t1 + ChronoDuration::seconds(2);
    let shared_key = format!("agent_session:as-r9-shared:{}", t1.to_rfc3339());
    let c1 = make_session_evt("as-r9-shared", &shared_key, "created", "retry", t1);
    let p2 = make_session_evt("as-r9-shared", "k-r9-p2", "prompted", "continue", t2);
    let u1 = make_session_evt("as-r9-shared", &shared_key, "update", "retry", t1);
    let echo_p2 = make_session_evt("as-r9-shared", "k-r9-echo-p2", "update", "continue", t3);

    let sc1 = ack_svc.clone();
    let oc1 = org.clone();
    let c1_task = tokio::spawn(async move { sc1.handle_event(&oc1, &c1).await });
    c1_entered.await.unwrap();

    assert!(matches!(
        ack_svc.handle_event(&org, &p2).await.unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));

    let su1 = ack_svc.clone();
    let ou1 = org.clone();
    let u1_task = tokio::spawn(async move { su1.handle_event(&ou1, &u1).await });
    wait_until_waiter_registered(&ack_svc, &org, "as-r9-shared", 1).await;
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 2);

    c1_release
        .send(Some((
            StatusCode::INTERNAL_SERVER_ERROR,
            "c1 transient failure".into(),
        )))
        .unwrap();
    assert!(c1_task.await.unwrap().is_err());
    assert!(
        matches!(
            u1_task.await.unwrap().unwrap(),
            AgentSessionAckOutcome::Acked(_)
        ),
        "shared-dedupe_key U1(t1) waking from failed C1(t1) must take over instead of suppressing as stale"
    );
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 3);
    assert!(matches!(
        ack_svc.handle_event(&org, &echo_p2).await.unwrap(),
        AgentSessionAckOutcome::DuplicateSuppressed { .. }
    ));

    // 2. Sequential retry after failed leader (`failed_authoritative_twins`): `P1("retry", t1)`
    //    fails transiently AFTER `P2("continue", t2)` has already committed. A fresh sequential
    //    `handle_event` delivery of `U1("retry", t1)` (arriving after `P1` dropped) MUST bypass
    //    stale suppression and ack Turn 1, while a delayed status echo with a DIFFERENT timestamp
    //    (`t1 + 100ms < t2`) is STILL suppressed as stale, and a replay of `U1` AFTER it commits
    //    is suppressed cleanly.
    state.graphql_requests.lock().unwrap().clear();
    let (seq_p1_entered, seq_p1_release) = state.enqueue_graphql_gate();
    let ts1 = Utc::now();
    let ts_echo = ts1 + ChronoDuration::milliseconds(100);
    let ts2 = ts1 + ChronoDuration::milliseconds(500);
    let seq_p1 = make_session_evt("as-r9-seq-retry", "k-r9-sp1", "prompted", "retry", ts1);
    let seq_p2 = make_session_evt("as-r9-seq-retry", "k-r9-sp2", "prompted", "continue", ts2);
    let seq_stale_echo =
        make_session_evt("as-r9-seq-retry", "k-r9-stale", "update", "retry", ts_echo);
    let seq_u1 = make_session_evt("as-r9-seq-retry", "k-r9-su1", "update", "retry", ts1);
    let seq_u1_replay = make_session_evt(
        "as-r9-seq-retry",
        "k-r9-su1-diff-key",
        "update",
        "retry",
        ts1,
    );

    let ssp1 = ack_svc.clone();
    let osp1 = org.clone();
    let seq_p1_task = tokio::spawn(async move { ssp1.handle_event(&osp1, &seq_p1).await });
    seq_p1_entered.await.unwrap();

    assert!(matches!(
        ack_svc.handle_event(&org, &seq_p2).await.unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));

    // Fail `P1` completely BEFORE `U1` arrives so `U1` starts a fresh sequential call.
    seq_p1_release
        .send(Some((
            StatusCode::INTERNAL_SERVER_ERROR,
            "seq p1 failure".into(),
        )))
        .unwrap();
    assert!(seq_p1_task.await.unwrap().is_err());

    // Delayed status echo with DIFFERENT `updated_at` (`ts1 + 100ms`) is STILL rejected as stale!
    assert!(
        matches!(
            ack_svc.handle_event(&org, &seq_stale_echo).await.unwrap(),
            AgentSessionAckOutcome::DuplicateSuppressed { .. }
        ),
        "failed twin marker for ts1 must not allow delayed status echo at ts1+100ms"
    );

    // Exact failed twin `U1(ts1)` arriving sequentially succeeds and clears the failed marker!
    assert!(
        matches!(
            ack_svc.handle_event(&org, &seq_u1).await.unwrap(),
            AgentSessionAckOutcome::Acked(_)
        ),
        "sequential retry of exact failed twin U1(ts1) must ack cleanly via failed_authoritative_twins"
    );
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 3);

    // After `U1(ts1)` commits, another delivery for `(retry, ts1)` is suppressed!
    assert!(matches!(
        ack_svc.handle_event(&org, &seq_u1_replay).await.unwrap(),
        AgentSessionAckOutcome::DuplicateSuppressed { .. }
    ));
    assert_eq!(state.graphql_requests.lock().unwrap().len(), 3);
}

#[tokio::test]
async fn oauth_refresh_cas_prevents_clobbering_or_deleting_concurrent_reauth_token() {
    let (base_url, state) = spawn_mock_linear_server().await;
    let cfg = mock_config(&base_url);
    let token_store = Arc::new(InMemoryLinearAgentTokenStore::new());
    let oauth_client = Arc::new(LinearOAuthClient::new(cfg).unwrap());

    let org = OrgId::new("org_cas").unwrap();
    let agent = AgentId::new("agent_cas").unwrap();

    token_store
        .put_app_credentials(
            &org,
            &agent,
            LinearOAuthAppCredentials {
                client_id: "client-cas".into(),
                client_secret: OAuthSecret::new_secret("client_secret_cas"),
                redirect_uri: Some("https://dispatch.example.com/oauth/callback".into()),
            },
        )
        .await
        .unwrap();

    // Direct CAS primitive sanity checks: mismatch/missing returns false, exact match returns true.
    let seed_tok = LinearAgentToken::new(
        OAuthSecret::new_bearer_token("lin_oauth_cas_seed"),
        Some(OAuthSecret::new_secret("lin_refresh_cas_seed")),
        vec!["read".into(), "write".into()],
        Some(Utc::now() + ChronoDuration::hours(1)),
        Utc::now(),
    );
    assert!(
        !token_store
            .put_token_if_current(
                &org,
                &agent,
                &OAuthSecret::new_bearer_token("lin_oauth_cas_seed"),
                seed_tok.clone(),
            )
            .await
            .unwrap()
    );
    assert!(
        !token_store
            .delete_token_if_current(
                &org,
                &agent,
                &OAuthSecret::new_bearer_token("lin_oauth_cas_seed"),
            )
            .await
            .unwrap()
    );
    token_store
        .put_token(&org, &agent, seed_tok.clone())
        .await
        .unwrap();
    assert!(
        !token_store
            .put_token_if_current(
                &org,
                &agent,
                &OAuthSecret::new_bearer_token("lin_oauth_wrong"),
                seed_tok.clone(),
            )
            .await
            .unwrap()
    );
    assert!(
        !token_store
            .delete_token_if_current(
                &org,
                &agent,
                &OAuthSecret::new_bearer_token("lin_oauth_wrong")
            )
            .await
            .unwrap()
    );
    assert!(
        token_store
            .delete_token_if_current(
                &org,
                &agent,
                &OAuthSecret::new_bearer_token("lin_oauth_cas_seed"),
            )
            .await
            .unwrap()
    );
    assert!(token_store.get_token(&org, &agent).await.unwrap().is_none());

    // 1. Overwrite-prevention: an in-flight refresh of an expired old token MUST NOT clobber a
    //    newly installed token written by a concurrent interactive `authorization_code` re-auth.
    let old_token_1 = LinearAgentToken::new(
        OAuthSecret::new_bearer_token("lin_oauth_old_1"),
        Some(OAuthSecret::new_secret("lin_refresh_old_1")),
        vec!["read".into(), "write".into()],
        Some(Utc::now() - ChronoDuration::seconds(10)),
        Utc::now() - ChronoDuration::hours(1),
    );
    token_store
        .put_token(&org, &agent, old_token_1)
        .await
        .unwrap();

    let (refresh1_entered, refresh1_release) = state.enqueue_oauth_gate();
    *state.oauth_custom_response.lock().unwrap() = Some(json!({
        "access_token": "lin_oauth_stale_refreshed_1",
        "refresh_token": "lin_refresh_stale_1",
        "token_type": "Bearer",
        "expires_in": 3600
    }));

    let client_1 = Arc::clone(&oauth_client);
    let store_1 = Arc::clone(&token_store);
    let org_1 = org.clone();
    let agent_1 = agent.clone();
    let refresh_task_1 = tokio::spawn(async move {
        client_1
            .get_valid_access_token_detached(store_1, org_1, agent_1, Utc::now())
            .await
    });
    refresh1_entered.await.unwrap();

    // Concurrent interactive `authorization_code` re-auth installs a fresh token while refresh is paused.
    let reauth_token_1 = LinearAgentToken::new(
        OAuthSecret::new_bearer_token("lin_oauth_reauth_fresh_1"),
        Some(OAuthSecret::new_secret("lin_refresh_reauth_1")),
        vec!["read".into(), "write".into()],
        Some(Utc::now() + ChronoDuration::hours(2)),
        Utc::now(),
    );
    token_store
        .put_token(&org, &agent, reauth_token_1)
        .await
        .unwrap();

    refresh1_release.send(None).unwrap();
    let returned_1 = refresh_task_1
        .await
        .unwrap()
        .expect("returns latest reauth token");
    assert_eq!(returned_1.access_token.expose(), "lin_oauth_reauth_fresh_1");
    let stored_1 = token_store
        .get_token(&org, &agent)
        .await
        .unwrap()
        .expect("reauth token must remain stored");
    assert_eq!(stored_1.access_token.expose(), "lin_oauth_reauth_fresh_1");
    assert_eq!(
        stored_1.refresh_token.as_ref().map(OAuthSecret::expose),
        Some("lin_refresh_reauth_1")
    );

    // 2. Delete-prevention on `400 invalid_grant`: an in-flight forced refresh of an old token that
    //    returns `400 invalid_grant` MUST NOT delete a newly installed interactive re-auth token!
    let old_token_2 = LinearAgentToken::new(
        OAuthSecret::new_bearer_token("lin_oauth_old_2"),
        Some(OAuthSecret::new_secret("lin_refresh_old_2")),
        vec!["read".into(), "write".into()],
        Some(Utc::now() + ChronoDuration::hours(1)),
        Utc::now(),
    );
    token_store
        .put_token(&org, &agent, old_token_2.clone())
        .await
        .unwrap();

    let (refresh2_entered, refresh2_release) = state.enqueue_oauth_gate();
    let client_2 = Arc::clone(&oauth_client);
    let store_2 = Arc::clone(&token_store);
    let org_2 = org.clone();
    let agent_2 = agent.clone();
    let failed_access_2 = old_token_2.access_token.clone();
    let refresh_task_2 = tokio::spawn(async move {
        client_2
            .force_refresh_access_token_detached(store_2, org_2, agent_2, failed_access_2)
            .await
    });
    refresh2_entered.await.unwrap();

    let reauth_token_2 = LinearAgentToken::new(
        OAuthSecret::new_bearer_token("lin_oauth_reauth_fresh_2"),
        Some(OAuthSecret::new_secret("lin_refresh_reauth_2")),
        vec!["read".into(), "write".into()],
        Some(Utc::now() + ChronoDuration::hours(2)),
        Utc::now(),
    );
    token_store
        .put_token(&org, &agent, reauth_token_2)
        .await
        .unwrap();

    refresh2_release
        .send(Some((
            StatusCode::BAD_REQUEST,
            r#"{"error":"invalid_grant","error_description":"refresh token revoked"}"#.into(),
        )))
        .unwrap();
    let returned_2 = refresh_task_2
        .await
        .unwrap()
        .expect("forced refresh returns concurrent reauth token instead of deleting it");
    assert_eq!(returned_2.access_token.expose(), "lin_oauth_reauth_fresh_2");
    let stored_2 = token_store
        .get_token(&org, &agent)
        .await
        .unwrap()
        .expect("reauth token must NOT be deleted by stale 400 invalid_grant");
    assert_eq!(stored_2.access_token.expose(), "lin_oauth_reauth_fresh_2");

    // 3. Concurrent explicit deletion (revocation/disconnect) during an in-flight refresh MUST NOT
    //    be resurrected by the completing refresh.
    let old_token_3 = LinearAgentToken::new(
        OAuthSecret::new_bearer_token("lin_oauth_old_3"),
        Some(OAuthSecret::new_secret("lin_refresh_old_3")),
        vec!["read".into(), "write".into()],
        Some(Utc::now() - ChronoDuration::seconds(10)),
        Utc::now() - ChronoDuration::hours(1),
    );
    token_store
        .put_token(&org, &agent, old_token_3)
        .await
        .unwrap();

    let (refresh3_entered, refresh3_release) = state.enqueue_oauth_gate();
    *state.oauth_custom_response.lock().unwrap() = Some(json!({
        "access_token": "lin_oauth_should_not_resurrect",
        "token_type": "Bearer",
        "expires_in": 3600
    }));
    let client_3 = Arc::clone(&oauth_client);
    let store_3 = Arc::clone(&token_store);
    let org_3 = org.clone();
    let agent_3 = agent.clone();
    let refresh_task_3 = tokio::spawn(async move {
        client_3
            .get_valid_access_token_detached(store_3, org_3, agent_3, Utc::now())
            .await
    });
    refresh3_entered.await.unwrap();

    assert!(token_store.delete_token(&org, &agent).await.unwrap());
    refresh3_release.send(None).unwrap();
    let err_3 = refresh_task_3
        .await
        .unwrap()
        .expect_err("deleted token must not be resurrected by in-flight refresh");
    assert!(matches!(err_3, LinearIdentityError::TokenNotFound { .. }));
    assert!(token_store.get_token(&org, &agent).await.unwrap().is_none());

    // 4. Concurrent deletion during a failing proactive refresh (`!force && !expired`) MUST return
    //    `TokenNotFound` instead of falling back to the revoked `current` token.
    let old_token_4 = LinearAgentToken::new(
        OAuthSecret::new_bearer_token("lin_oauth_old_4_leeway"),
        Some(OAuthSecret::new_secret("lin_refresh_old_4")),
        vec!["read".into(), "write".into()],
        Some(Utc::now() + ChronoDuration::seconds(30)),
        Utc::now(),
    );
    token_store
        .put_token(&org, &agent, old_token_4)
        .await
        .unwrap();

    let (refresh4_entered, refresh4_release) = state.enqueue_oauth_gate();
    let client_4 = Arc::clone(&oauth_client);
    let store_4 = Arc::clone(&token_store);
    let org_4 = org.clone();
    let agent_4 = agent.clone();
    let refresh_task_4 = tokio::spawn(async move {
        client_4
            .get_valid_access_token_detached(store_4, org_4, agent_4, Utc::now())
            .await
    });
    refresh4_entered.await.unwrap();

    assert!(token_store.delete_token(&org, &agent).await.unwrap());
    refresh4_release
        .send(Some((
            StatusCode::SERVICE_UNAVAILABLE,
            "oauth transient 503".into(),
        )))
        .unwrap();
    let err_4 = refresh_task_4
        .await
        .unwrap()
        .expect_err("proactive refresh failure must not return concurrently revoked token");
    assert!(matches!(err_4, LinearIdentityError::TokenNotFound { .. }));
    assert!(token_store.get_token(&org, &agent).await.unwrap().is_none());

    // 5. Transient refresh error (`503`) during a forced refresh returns a fresh token installed by
    //    a concurrent interactive re-auth rather than failing the caller with the stale error.
    let old_token_5 = LinearAgentToken::new(
        OAuthSecret::new_bearer_token("lin_oauth_old_5"),
        Some(OAuthSecret::new_secret("lin_refresh_old_5")),
        vec!["read".into(), "write".into()],
        Some(Utc::now() + ChronoDuration::hours(1)),
        Utc::now(),
    );
    token_store
        .put_token(&org, &agent, old_token_5.clone())
        .await
        .unwrap();

    let (refresh5_entered, refresh5_release) = state.enqueue_oauth_gate();
    let client_5 = Arc::clone(&oauth_client);
    let store_5 = Arc::clone(&token_store);
    let org_5 = org.clone();
    let agent_5 = agent.clone();
    let failed_access_5 = old_token_5.access_token.clone();
    let refresh_task_5 = tokio::spawn(async move {
        client_5
            .force_refresh_access_token_detached(store_5, org_5, agent_5, failed_access_5)
            .await
    });
    refresh5_entered.await.unwrap();

    let reauth_token_5 = LinearAgentToken::new(
        OAuthSecret::new_bearer_token("lin_oauth_reauth_fresh_5"),
        Some(OAuthSecret::new_secret("lin_refresh_reauth_5")),
        vec!["read".into(), "write".into()],
        Some(Utc::now() + ChronoDuration::hours(2)),
        Utc::now(),
    );
    token_store
        .put_token(&org, &agent, reauth_token_5)
        .await
        .unwrap();

    refresh5_release
        .send(Some((
            StatusCode::SERVICE_UNAVAILABLE,
            "oauth transient 503".into(),
        )))
        .unwrap();
    let returned_5 = refresh_task_5.await.unwrap().expect(
        "transient refresh error should return fresh token installed by concurrent re-auth",
    );
    assert_eq!(returned_5.access_token.expose(), "lin_oauth_reauth_fresh_5");
    assert_eq!(
        token_store
            .get_token(&org, &agent)
            .await
            .unwrap()
            .unwrap()
            .access_token
            .expose(),
        "lin_oauth_reauth_fresh_5"
    );
}

#[tokio::test]
async fn router_dual_stream_fallback_suppression_requires_authoritative_updated_at() {
    let identity_store = Arc::new(InMemoryLinearIdentityStore::new());
    let registry = LinearIdentityRegistry::new(identity_store);
    let router = LinearEventRouter::new(registry.clone());

    let org = OrgId::new("org_router_ts").unwrap();
    let planner = AgentId::new("agent_router_ts").unwrap();
    registry
        .register(RegisterLinearAgentIdentityRequest {
            org_id: org.clone(),
            agent_id: planner.clone(),
            eligibility: AgentIdentityEligibility::addressable(),
            linear_app_id: "app-router-ts".into(),
            linear_actor_id: "lin-actor-router-ts".into(),
            oauth_client_id: "client-router-ts".into(),
            mention_handle: "planner".into(),
            oauth_scopes: vec!["read".into(), "write".into()],
            enabled: true,
        })
        .await
        .unwrap();

    let make_evt = |session_id: &str,
                    action: &str,
                    prompt: &str,
                    ts: chrono::DateTime<Utc>,
                    has_server_timestamp: bool,
                    has_updated_at: bool| {
        NormalizedLinearEvent {
            dedupe_key: format!("{session_id}:{action}:{ts}"),
            resource: ResourceKind::AgentSession,
            action: action.into(),
            entity_id: session_id.into(),
            created_at: Some(ts),
            updated_at: ts,
            has_server_timestamp,
            has_updated_at,
            observed_at: ts,
            source: EventSource::Subscription,
            field_shape: vec!["id".into()],
            issue: None,
            comment: None,
            agent_session: Some(LinearAgentSessionEventSnapshot {
                issue_id: Some("lin-issue-1".into()),
                app_user_id: Some("lin-actor-router-ts".into()),
                actor_id: None,
                status: Some("active".into()),
                prompt_body: Some(prompt.into()),
                assignee_id: None,
                delegate_id: None,
            }),
        }
    };

    let t0 = Utc::now();

    // 1. Untimestamped `update` fallback (`has_updated_at: false`, e.g. `createdAt` fallback) MUST
    //    NOT suppress a trailing `prompted` turn sharing the same `createdAt` and prompt text.
    let unauth_upd = make_evt("as-rtr-unauth", "update", "retry", t0, true, false);
    assert_eq!(
        router.route_event(&org, &unauth_upd).await.unwrap().len(),
        1
    );
    let unauth_prompted = make_evt("as-rtr-unauth", "prompted", "retry", t0, true, false);
    assert_eq!(
        router
            .route_event(&org, &unauth_prompted)
            .await
            .unwrap()
            .len(),
        1,
        "non-authoritative createdAt-fallback update must not suppress trailing prompted turn"
    );

    // 2. Authoritative `update` fallback (`has_updated_at: true`) followed by a `prompted` payload
    //    missing `updatedAt` (`has_updated_at: false`) MUST NOT suppress the `prompted` turn.
    let auth_upd_only = make_evt("as-rtr-mixed", "update", "deploy", t0, true, true);
    assert_eq!(
        router
            .route_event(&org, &auth_upd_only)
            .await
            .unwrap()
            .len(),
        1
    );
    let unauth_prompted_mixed = make_evt("as-rtr-mixed", "prompted", "deploy", t0, true, false);
    assert_eq!(
        router
            .route_event(&org, &unauth_prompted_mixed)
            .await
            .unwrap()
            .len(),
        1,
        "prompted missing authoritative updatedAt must not be falsely suppressed"
    );

    // 3. Authoritative `update` fallback followed by authoritative `prompted` with identical
    //    `(prompt_hash, updated_at)` STILL suppresses the dual-stream duplicate, while a later
    //    authoritative `prompted` at `t1 > t0` routes normally.
    let auth_upd = make_evt("as-rtr-auth", "update", "status", t0, true, true);
    assert_eq!(router.route_event(&org, &auth_upd).await.unwrap().len(), 1);
    let auth_dup_prompted = make_evt("as-rtr-auth", "prompted", "status", t0, true, true);
    assert!(
        router
            .route_event(&org, &auth_dup_prompted)
            .await
            .unwrap()
            .is_empty(),
        "authoritative dual-stream duplicate with same (prompt, updated_at) must still suppress"
    );
    let auth_next_prompted = make_evt(
        "as-rtr-auth",
        "prompted",
        "status",
        t0 + ChronoDuration::seconds(2),
        true,
        true,
    );
    assert_eq!(
        router
            .route_event(&org, &auth_next_prompted)
            .await
            .unwrap()
            .len(),
        1
    );
}
