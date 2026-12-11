//! Deterministic offline mock-HTTP integration tests for native Linear `actor=app` OAuth agent
//! identities, attributed GraphQL mutations, `@mention`/`AgentSession` routing, and `<2s`
//! `AgentSession` acknowledgements.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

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
    LinearAgentToken, LinearAgentTokenStore, LinearEventRouter, LinearIdentitiesConfig,
    LinearIdentityError, LinearIdentityRegistry, LinearOAuthAppCredentials, LinearOAuthClient,
    OAuthSecret, RegisterLinearAgentIdentityRequest, ReqwestLinearAgentGraphqlClient,
};
use dispatch_server::linear_subscriptions::client::extract_subscription_events;
use dispatch_server::linear_subscriptions::{
    EventSource, LinearAgentSessionEventSnapshot, LinearCommentEventSnapshot,
    LinearIssueEventSnapshot, NormalizedLinearEvent, ResourceKind,
};
use serde_json::{Value, json};
use tokio::net::TcpListener;

#[derive(Debug, Clone)]
struct RecordedRequest {
    auth_header: Option<String>,
    body: Value,
}

#[derive(Default)]
struct MockLinearState {
    oauth_forms: Mutex<Vec<HashMap<String, String>>>,
    graphql_requests: Mutex<Vec<RecordedRequest>>,
    issue_assignee_id: Mutex<Option<String>>,
    issue_delegate_id: Mutex<Option<String>>,
    fail_next_oauth_with: Mutex<Option<(StatusCode, String)>>,
    fail_next_graphql_with: Mutex<Option<(StatusCode, String)>>,
    graphql_delay: Mutex<Option<Duration>>,
    oauth_redirect_location: Mutex<Option<String>>,
    activity_counter: Mutex<u64>,
    comment_counter: Mutex<u64>,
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
            prompt_body: None,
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
            AgentActivityKind::Response,
            "paused",
        ),
        (
            "sess-offline",
            "created",
            None,
            AgentAvailability::Offline,
            AgentActivityKind::Response,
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

    // 2. `updated` event without a new prompt is ignored cleanly without sending spam.
    let no_prompt_update = make_session_event("sess-noprompt", "updated", None);
    assert!(matches!(
        ack_svc.handle_event(&org, &no_prompt_update).await.unwrap(),
        AgentSessionAckOutcome::Ignored { .. }
    ));

    // 3. Transient failure does NOT poison dedupe cache; retry succeeds.
    *state.fail_next_graphql_with.lock().unwrap() =
        Some((StatusCode::INTERNAL_SERVER_ERROR, "transient 500".into()));
    let retry_event = make_session_event("sess-retry", "created", None);
    assert!(ack_svc.handle_event(&org, &retry_event).await.is_err());
    assert!(matches!(
        ack_svc.handle_event(&org, &retry_event).await.unwrap(),
        AgentSessionAckOutcome::Acked(_)
    ));

    // 4. Slow endpoint exceeding `ack_http_timeout` surfaces `AckTimeout` well inside the 2s SLA.
    *state.graphql_delay.lock().unwrap() = Some(Duration::from_millis(750));
    let slow_event = make_session_event("sess-slow", "created", None);
    let err = ack_svc
        .handle_event(&org, &slow_event)
        .await
        .expect_err("slow ack must time out inside SLA budget");
    assert!(matches!(
        err,
        LinearIdentityError::AckTimeout { .. } | LinearIdentityError::Http(_)
    ));
}
