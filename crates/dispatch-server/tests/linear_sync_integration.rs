//! End-to-end unit and mock-HTTP/WebSocket integration tests for production Linear bidirectional
//! synchronization and subscription client edge-case hardening.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::routing::post;
use axum::{Json, Router};
use chrono::{Duration as ChronoDuration, Utc};
use dispatch_core::{
    AgentId, ExecutionId, ExecutionOutcome, ExecutionRecord, GitCommitSha, OrgId, ProductId,
    ProjectId, PullRequestRef, RepoIdentifier, ReviewGate, ReviewId, ReviewPolicy, ReviewRecord,
    ReviewVerdict, StopControl, StopScope, TeamId, TicketId, TicketKind, TicketStage,
    TicketWorkflow, WorkflowError,
};
use dispatch_server::db::{DbError, LinearTeamStatusMapping, TicketRecord};
use dispatch_server::linear_subscriptions::{
    EventSource, GRAPHQL_TRANSPORT_WS_PROTOCOL, LinearAuth, LinearHttpClient,
    LinearIssueEventSnapshot, LinearSubscriptionClient, LinearSubscriptionConfig, LinearSyncError,
    NormalizedLinearEvent, ResourceKind, ServerMessage, SessionCommand, SubscriptionOperation,
};
use dispatch_server::linear_sync::{
    BlockerContext, BufferedOutboundMutation, CreateWorkflowStateInput, ExternalStopReason,
    InMemoryLinearGraphqlClient, InMemorySyncStore, InboundSyncOutcome, LinearBidirectionalError,
    LinearGraphqlClient, LinearIssueSnapshot, LinearIssueUpdateResult, LinearSyncConfig,
    LinearSyncEngine, LinearWorkflowState, OutageConflictReason, OutageOverflowPolicy,
    OutboundSyncOutcome, ReqwestLinearGraphqlClient, SyncHealth, SyncNotification, SyncStore,
    TeamBindingRecord, TicketAssignmentExpectation, UpdateLinearIssueInput, upsert_stage_mapping,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{Notify, mpsc};
use tokio_tungstenite::accept_hdr_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{
    ErrorResponse, Request as WsRequest, Response as WsResponse,
};

const TEST_API_KEY: &str = "lin_api_test_bidirectional_sync_key";

async fn spawn_http_mock(app: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind mock http");
    let addr = listener.local_addr().expect("local addr");
    tokio::spawn(async move {
        axum::serve(listener, app).await.expect("serve mock http");
    });
    format!("http://{addr}")
}

fn accept_graphql_ws_callback(
    expected_auth: &'static str,
) -> impl FnOnce(&WsRequest, WsResponse) -> Result<WsResponse, ErrorResponse> {
    move |req: &WsRequest, mut resp: WsResponse| {
        let auth = req
            .headers()
            .get("authorization")
            .and_then(|v| v.to_str().ok());
        assert_eq!(auth, Some(expected_auth));
        resp.headers_mut().insert(
            "sec-websocket-protocol",
            GRAPHQL_TRANSPORT_WS_PROTOCOL.parse().expect("subprotocol"),
        );
        Ok(resp)
    }
}

fn standard_five_states() -> Vec<LinearWorkflowState> {
    vec![
        LinearWorkflowState {
            id: "st-backlog".into(),
            name: "Backlog".into(),
            state_type: "backlog".into(),
            position: 0.0,
        },
        LinearWorkflowState {
            id: "st-ready".into(),
            name: "Todo".into(),
            state_type: "unstarted".into(),
            position: 1.0,
        },
        LinearWorkflowState {
            id: "st-in-progress".into(),
            name: "In Progress".into(),
            state_type: "started".into(),
            position: 2.0,
        },
        LinearWorkflowState {
            id: "st-in-review".into(),
            name: "In Review".into(),
            state_type: "started".into(),
            position: 3.0,
        },
        LinearWorkflowState {
            id: "st-done".into(),
            name: "Done".into(),
            state_type: "completed".into(),
            position: 4.0,
        },
    ]
}

fn make_ticket(
    org_id: &OrgId,
    ticket_id: &str,
    linear_issue_id: Option<&str>,
    stage: TicketStage,
    kind: TicketKind,
) -> TicketRecord {
    let now = Utc::now();
    TicketRecord {
        id: TicketId::new(ticket_id).unwrap(),
        org_id: org_id.clone(),
        product_id: ProductId::new("prod_1").unwrap(),
        project_id: ProjectId::new("proj_1").unwrap(),
        parent_ticket_id: None,
        assigned_agent_id: Some(AgentId::new("agt_1").unwrap()),
        linear_issue_id: linear_issue_id.map(str::to_string),
        title: format!("Ticket {ticket_id}"),
        description: "Initial description".to_string(),
        workflow: TicketWorkflow::new_with_kind(stage, kind).unwrap(),
        created_at: now,
        updated_at: now,
    }
}

fn make_running_execution(org_id: &OrgId, exec_id: &str, ticket_id: &str) -> ExecutionRecord {
    ExecutionRecord::from_persisted(
        ExecutionId::new(exec_id).unwrap(),
        org_id.clone(),
        ProjectId::new("proj_1").unwrap(),
        TicketId::new(ticket_id).unwrap(),
        vec![],
        AgentId::new("agt_1").unwrap(),
        None,
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap()
}

#[tokio::test]
async fn team_enrollment_provisions_blocked_state_over_mock_graphql_http_and_reuses_existing() {
    #[derive(Default)]
    struct MockServerState {
        created_blocked_calls: usize,
        team_states: HashMap<String, Vec<Value>>,
    }

    let server_state = Arc::new(Mutex::new(MockServerState::default()));
    {
        let mut st = server_state.lock().unwrap();
        st.team_states.insert(
            "lin-team-no-blocked".into(),
            vec![
                json!({ "id": "s-b", "name": "Backlog", "type": "backlog", "position": 0.0 }),
                json!({ "id": "s-r", "name": "Todo", "type": "unstarted", "position": 1.0 }),
                json!({ "id": "s-p", "name": "In Progress", "type": "started", "position": 2.0 }),
                json!({ "id": "s-v", "name": "In Review", "type": "started", "position": 3.0 }),
                json!({ "id": "s-d", "name": "Done", "type": "completed", "position": 4.0 }),
            ],
        );
        st.team_states.insert(
            "lin-team-has-blocked".into(),
            vec![
                json!({ "id": "b-b", "name": "Backlog", "type": "backlog", "position": 0.0 }),
                json!({ "id": "b-r", "name": "Ready", "type": "unstarted", "position": 1.0 }),
                json!({ "id": "b-p", "name": "In Progress", "type": "started", "position": 2.0 }),
                json!({ "id": "b-blk", "name": "BLOCKED", "type": "started", "position": 2.5 }),
                json!({ "id": "b-v", "name": "Code Review", "type": "started", "position": 3.0 }),
                json!({ "id": "b-d", "name": "Done", "type": "completed", "position": 4.0 }),
            ],
        );
    }

    let state_clone = Arc::clone(&server_state);
    let app = Router::new().route(
        "/graphql",
        post(move |Json(body): Json<Value>| {
            let state = Arc::clone(&state_clone);
            async move {
                let query = body.get("query").and_then(Value::as_str).unwrap_or("");
                if query.contains("DispatchTeamWorkflowStates") {
                    let team_id = body
                        .pointer("/variables/teamId")
                        .and_then(Value::as_str)
                        .unwrap_or("");
                    let nodes = state
                        .lock()
                        .unwrap()
                        .team_states
                        .get(team_id)
                        .cloned()
                        .unwrap_or_default();
                    Json(json!({
                        "data": {
                            "team": {
                                "id": team_id,
                                "states": { "nodes": nodes }
                            }
                        }
                    }))
                } else if query.contains("DispatchWorkflowStateCreate") {
                    let mut st = state.lock().unwrap();
                    st.created_blocked_calls += 1;
                    let name = body
                        .pointer("/variables/input/name")
                        .and_then(Value::as_str)
                        .unwrap_or("Blocked")
                        .to_string();
                    let state_type = body
                        .pointer("/variables/input/type")
                        .and_then(Value::as_str)
                        .unwrap_or("started")
                        .to_string();
                    let created = json!({
                        "id": "s-created-blocked",
                        "name": name,
                        "type": state_type,
                        "position": 5.0
                    });
                    if let Some(team_id) = body
                        .pointer("/variables/input/teamId")
                        .and_then(Value::as_str)
                    {
                        st.team_states
                            .entry(team_id.to_string())
                            .or_default()
                            .push(created.clone());
                    }
                    Json(json!({
                        "data": {
                            "workflowStateCreate": {
                                "success": true,
                                "workflowState": created
                            }
                        }
                    }))
                } else {
                    Json(json!({ "errors": [{ "message": "unexpected query" }] }))
                }
            }
        }),
    );
    let http_base = spawn_http_mock(app).await;

    let graphql = Arc::new(
        ReqwestLinearGraphqlClient::new(
            format!("{http_base}/graphql"),
            LinearAuth::personal_api_key(TEST_API_KEY),
            Duration::from_secs(5),
        )
        .expect("graphql client"),
    );
    let store = Arc::new(InMemorySyncStore::new());
    let engine = LinearSyncEngine::new(LinearSyncConfig::default(), graphql, Arc::clone(&store))
        .expect("engine");

    let org = OrgId::new("org_1").unwrap();
    let team_a = TeamId::new("team_a").unwrap();
    let team_b = TeamId::new("team_b").unwrap();

    // Team A lacks Blocked -> engine provisions it via workflowStateCreate and persists all 6 stages.
    let summary_a = engine
        .enroll_team(org.clone(), team_a.clone(), "lin-team-no-blocked", None)
        .await
        .expect("enroll team A");
    assert!(summary_a.created_blocked_state);
    assert_eq!(summary_a.mappings.len(), 6);
    assert_eq!(server_state.lock().unwrap().created_blocked_calls, 1);

    let blocked_a = store
        .find_mapping_by_stage(&org, &team_a, TicketStage::Blocked)
        .await
        .unwrap()
        .expect("blocked mapping A");
    assert_eq!(blocked_a.linear_state_id, "s-created-blocked");
    assert_eq!(blocked_a.linear_state_name, "Blocked");

    // Team B already has uppercase "BLOCKED" -> case-insensitive reuse, no workflowStateCreate.
    let summary_b = engine
        .enroll_team(org.clone(), team_b.clone(), "lin-team-has-blocked", None)
        .await
        .expect("enroll team B");
    assert!(!summary_b.created_blocked_state);
    assert_eq!(server_state.lock().unwrap().created_blocked_calls, 1);
    let blocked_b = store
        .find_mapping_by_stage(&org, &team_b, TicketStage::Blocked)
        .await
        .unwrap()
        .expect("blocked mapping B");
    assert_eq!(blocked_b.linear_state_id, "b-blk");

    // Single-stage upsert updates one mapping cleanly without disturbing sibling stages.
    upsert_stage_mapping(
        store.as_ref(),
        &LinearTeamStatusMapping {
            org_id: org.clone(),
            team_id: team_b.clone(),
            stage: TicketStage::Ready,
            linear_state_id: "b-ready-custom".into(),
            linear_state_name: "Ready Custom".into(),
            linear_state_type: "unstarted".into(),
        },
    )
    .await
    .expect("upsert single mapping");
    assert_eq!(
        store
            .find_mapping_by_stage(&org, &team_b, TicketStage::Ready)
            .await
            .unwrap()
            .unwrap()
            .linear_state_id,
        "b-ready-custom"
    );
}

#[tokio::test]
async fn outbound_and_inbound_block_unblock_preserves_and_restores_prior_stage() {
    let graphql = Arc::new(InMemoryLinearGraphqlClient::new());
    let store = Arc::new(InMemorySyncStore::new());
    graphql.set_team_states("lin-team-1", standard_five_states());

    let engine = LinearSyncEngine::new(
        LinearSyncConfig::default(),
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine");
    let org = OrgId::new("org_1").unwrap();
    let team = TeamId::new("team_1").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-1", None)
        .await
        .expect("enroll");

    let blocked_state_id = store
        .find_mapping_by_stage(&org, &team, TicketStage::Blocked)
        .await
        .unwrap()
        .unwrap()
        .linear_state_id;

    let tkt = make_ticket(
        &org,
        "tkt_block",
        Some("lin-iss-block"),
        TicketStage::InReview,
        TicketKind::Code,
    );
    store.insert_ticket(tkt.clone());
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-iss-block".into(),
        team_id: Some("lin-team-1".into()),
        project_id: None,
        state_id: Some("st-in-review".into()),
        state_name: Some("In Review".into()),
        state_type: Some("started".into()),
        assignee_id: None,
        delegate_id: Some("app-dispatch".into()),
        title: Some(tkt.title.clone()),
        description: Some(tkt.description.clone()),
        updated_at: Utc::now(),
    });

    // Outbound block from InReview -> Blocked records prior_stage = InReview and pushes Blocked.
    let block_out = engine
        .push_block_ticket(
            &org,
            &team,
            &tkt.id,
            BlockerContext::new("Waiting on approval", "owner", "Approve change"),
        )
        .await
        .expect("push block");
    assert!(matches!(
        block_out,
        OutboundSyncOutcome::Pushed {
            stage: TicketStage::Blocked,
            ..
        }
    ));
    let persisted = store.get_ticket_sync(&org, &tkt.id).unwrap();
    assert_eq!(persisted.workflow.stage(), TicketStage::Blocked);
    assert_eq!(
        persisted.workflow.blocker().unwrap().prior_stage,
        TicketStage::InReview
    );
    assert_eq!(
        graphql
            .get_issue_sync("lin-iss-block")
            .unwrap()
            .state_id
            .as_deref(),
        Some(blocked_state_id.as_str())
    );

    // Outbound unblock restores InReview and pushes InReview back to Linear.
    let unblock_out = engine
        .push_unblock_ticket(&org, &team, &tkt.id)
        .await
        .expect("push unblock");
    assert!(matches!(
        unblock_out,
        OutboundSyncOutcome::Pushed {
            stage: TicketStage::InReview,
            ..
        }
    ));
    let restored = store.get_ticket_sync(&org, &tkt.id).unwrap();
    assert_eq!(restored.workflow.stage(), TicketStage::InReview);
    assert!(restored.workflow.blocker().is_none());
    assert_eq!(
        graphql
            .get_issue_sync("lin-iss-block")
            .unwrap()
            .state_id
            .as_deref(),
        Some("st-in-review")
    );

    // Inbound external move InReview -> Blocked -> Ready preserves prior_stage then unblocks + steps.
    let t_block = Utc::now() + ChronoDuration::seconds(2);
    let inbound_block = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-iss-block",
            t_block,
        ),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-iss-block".into(),
        created_at: None,
        updated_at: t_block,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: t_block,
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-1".into()),
            state_id: Some(blocked_state_id),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    engine
        .handle_inbound_event(&inbound_block)
        .await
        .expect("inbound block");
    let blocked_in = store.get_ticket_sync(&org, &tkt.id).unwrap();
    assert_eq!(blocked_in.workflow.stage(), TicketStage::Blocked);
    assert_eq!(
        blocked_in.workflow.blocker().unwrap().prior_stage,
        TicketStage::InReview
    );

    let t_unblock = t_block + ChronoDuration::seconds(2);
    let inbound_unblock_to_ready = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-iss-block",
            t_unblock,
        ),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-iss-block".into(),
        created_at: None,
        updated_at: t_unblock,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: t_unblock,
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-1".into()),
            state_id: Some("st-ready".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    engine
        .handle_inbound_event(&inbound_unblock_to_ready)
        .await
        .expect("inbound unblock to ready");
    let after_unblock = store.get_ticket_sync(&org, &tkt.id).unwrap();
    assert_eq!(after_unblock.workflow.stage(), TicketStage::Ready);
    assert!(after_unblock.workflow.blocker().is_none());
}

#[tokio::test]
async fn live_websocket_bridge_suppresses_echoes_and_triggers_stop_ticket_on_external_edits() {
    let echo_ts = Utc::now();
    let echo_ts_str = echo_ts.to_rfc3339();
    let ext_move_ts = (echo_ts + ChronoDuration::seconds(2)).to_rfc3339();
    let ext_delegate_ts = (echo_ts + ChronoDuration::seconds(3)).to_rfc3339();
    let ext_assignee_ts = (echo_ts + ChronoDuration::seconds(4)).to_rfc3339();

    let echo_ts_http = echo_ts_str.clone();
    let http_app = Router::new().route(
        "/graphql",
        post(move |Json(body): Json<Value>| {
            let echo_ts_val = echo_ts_http.clone();
            async move {
                let query = body.get("query").and_then(Value::as_str).unwrap_or("");
                if query.contains("DispatchTeamWorkflowStates") {
                    Json(json!({
                        "data": {
                            "team": {
                                "id": "lin-team-ws",
                                "states": {
                                    "nodes": [
                                        { "id": "st-b", "name": "Backlog", "type": "backlog", "position": 0.0 },
                                        { "id": "st-r", "name": "Todo", "type": "unstarted", "position": 1.0 },
                                        { "id": "st-p", "name": "In Progress", "type": "started", "position": 2.0 },
                                        { "id": "st-blk", "name": "Blocked", "type": "started", "position": 2.5 },
                                        { "id": "st-v", "name": "In Review", "type": "started", "position": 3.0 },
                                        { "id": "st-d", "name": "Done", "type": "completed", "position": 4.0 }
                                    ]
                                }
                            }
                        }
                    }))
                } else if query.contains("DispatchIssueUpdate") {
                    let id = body
                        .pointer("/variables/id")
                        .and_then(Value::as_str)
                        .unwrap_or("lin-1");
                    let state_id = body
                        .pointer("/variables/input/stateId")
                        .and_then(Value::as_str)
                        .unwrap_or("st-p");
                    Json(json!({
                        "data": {
                            "issueUpdate": {
                                "success": true,
                                "issue": {
                                    "id": id,
                                    "updatedAt": echo_ts_val,
                                    "state": { "id": state_id, "name": "In Progress", "type": "started" }
                                }
                            }
                        }
                    }))
                } else {
                    Json(json!({ "errors": [{ "message": "unexpected graphql request" }] }))
                }
            }
        }),
    );
    let http_base = spawn_http_mock(http_app).await;

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("ws addr");
    let release_ws_frames = Arc::new(Notify::new());
    let release_ws_srv = Arc::clone(&release_ws_frames);
    let ws_ready = Arc::new(Notify::new());
    let ws_ready_srv = Arc::clone(&ws_ready);

    let ws_server = tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.expect("accept");
        let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
            .await
            .expect("upgrade");
        let _ = ws.next().await; // connection_init
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();
        let _ = ws.next().await; // subscribe
        ws_ready_srv.notify_one();

        release_ws_srv.notified().await;

        let frames = vec![
            // 1. Echo of Dispatch's own outbound push (`lin-echo` -> `st-p` at echo_ts).
            json!({
                "data": {
                    "issueUpdated": {
                        "id": "lin-echo",
                        "updatedAt": echo_ts_str,
                        "team": { "id": "lin-team-ws" },
                        "state": { "id": "st-p", "name": "In Progress", "type": "started" },
                        "delegate": { "id": "app-dispatch" },
                        "title": "Echoed title update"
                    }
                }
            }),
            // 2. External stage move out of InProgress -> Ready on `lin-ext-move`.
            json!({
                "data": {
                    "issueUpdated": {
                        "id": "lin-ext-move",
                        "updatedAt": ext_move_ts,
                        "team": { "id": "lin-team-ws" },
                        "state": { "id": "st-r", "name": "Todo", "type": "unstarted" },
                        "delegate": { "id": "app-dispatch" }
                    }
                }
            }),
            // 3. External delegate reassignment while still InProgress on `lin-ext-delegate`.
            json!({
                "data": {
                    "issueUpdated": {
                        "id": "lin-ext-delegate",
                        "updatedAt": ext_delegate_ts,
                        "team": { "id": "lin-team-ws" },
                        "state": { "id": "st-p", "name": "In Progress", "type": "started" },
                        "delegate": { "id": "other-agent-or-human" }
                    }
                }
            }),
            // 4. External assignee reassignment while still InProgress on `lin-ext-assignee`.
            json!({
                "data": {
                    "issueUpdated": {
                        "id": "lin-ext-assignee",
                        "updatedAt": ext_assignee_ts,
                        "team": { "id": "lin-team-ws" },
                        "state": { "id": "st-p", "name": "In Progress", "type": "started" },
                        "delegate": { "id": "app-dispatch" },
                        "assignee": { "id": "human-override" }
                    }
                }
            }),
        ];

        for payload in frames {
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::Next {
                    id: "issue-updated".into(),
                    payload,
                })
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();
        }

        while let Some(Ok(msg)) = ws.next().await {
            if matches!(msg, Message::Close(_)) {
                break;
            }
        }
    });

    let graphql = Arc::new(
        ReqwestLinearGraphqlClient::new(
            format!("{http_base}/graphql"),
            LinearAuth::personal_api_key(TEST_API_KEY),
            Duration::from_secs(5),
        )
        .expect("graphql"),
    );
    let store = Arc::new(InMemorySyncStore::new());
    let (notif_tx, mut notif_rx) = mpsc::channel(32);
    let sync_cfg = LinearSyncConfig {
        dispatch_actor_id: Some("app-dispatch".into()),
        ..Default::default()
    };
    let engine = LinearSyncEngine::new(sync_cfg, graphql, Arc::clone(&store))
        .expect("engine")
        .with_notifications(notif_tx);

    let org = OrgId::new("org_1").unwrap();
    let team = TeamId::new("team_ws").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-ws", None)
        .await
        .expect("enroll");

    // Seed 4 tickets + active running executions.
    let tkt_echo = make_ticket(
        &org,
        "tkt_echo",
        Some("lin-echo"),
        TicketStage::Ready,
        TicketKind::Code,
    );
    let tkt_move = make_ticket(
        &org,
        "tkt_move",
        Some("lin-ext-move"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    let tkt_delegate = make_ticket(
        &org,
        "tkt_delegate",
        Some("lin-ext-delegate"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    let tkt_assignee = make_ticket(
        &org,
        "tkt_assignee",
        Some("lin-ext-assignee"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    for t in [&tkt_echo, &tkt_move, &tkt_delegate, &tkt_assignee] {
        store.insert_ticket(t.clone());
    }
    store.insert_execution(make_running_execution(&org, "exec_echo", "tkt_echo"));
    store.insert_execution(make_running_execution(&org, "exec_move", "tkt_move"));
    store.insert_execution(make_running_execution(
        &org,
        "exec_delegate",
        "tkt_delegate",
    ));
    store.insert_execution(make_running_execution(
        &org,
        "exec_assignee",
        "tkt_assignee",
    ));
    engine.register_ticket_assignment(
        "lin-ext-assignee",
        TicketAssignmentExpectation {
            expected_delegate_id: Some("app-dispatch".into()),
            expected_assignee_id: Some("user-original".into()),
        },
    );

    // Start live WebSocket subscription client bridged into LinearSyncEngine.
    let mut sub_cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("sub cfg");
    sub_cfg.http_url = format!("{http_base}/graphql");
    sub_cfg.ws_url = format!("ws://{ws_addr}/graphql");
    let sub_client = LinearSubscriptionClient::new(sub_cfg).expect("sub client");

    let (event_tx, event_rx) = mpsc::channel(32);
    let (cmd_tx, cmd_rx) = mpsc::channel(8);
    let sub_task = tokio::spawn(async move {
        sub_client
            .run_with_reconnect(
                vec![SubscriptionOperation::new(
                    "issue-updated",
                    "subscription { issueUpdated { id updatedAt state { id name type } assignee { id } delegate { id } team { id } title } }",
                )],
                event_tx,
                cmd_rx,
                None,
                None,
                Some(0),
            )
            .await
            .expect("sub runner")
    });
    let bridge_engine = engine.clone();
    let bridge_task =
        tokio::spawn(async move { bridge_engine.run_event_stream(event_rx).await.unwrap() });

    tokio::time::timeout(Duration::from_secs(5), ws_ready.notified())
        .await
        .expect("ws subscribed");

    // Push Dispatch's own outbound stage transition (`Ready -> InProgress`), then release WS frames.
    let pushed = engine
        .push_stage_transition(&org, &team, &tkt_echo.id, TicketStage::InProgress)
        .await
        .expect("outbound push");
    assert!(matches!(
        pushed,
        OutboundSyncOutcome::Pushed {
            stage: TicketStage::InProgress,
            ..
        }
    ));
    release_ws_frames.notify_one();

    // Wait for all 3 ExternalStopTriggered notifications (move, delegate, assignee).
    let mut external_stops = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        while external_stops.len() < 3 {
            if let Some(SyncNotification::ExternalStopTriggered(stop)) = notif_rx.recv().await {
                external_stops.push(stop);
            }
        }
    })
    .await
    .expect("receive 3 external stop notifications");

    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let _ = sub_task.await.expect("join sub");
    let processed = bridge_task.await.expect("join bridge");
    ws_server.await.expect("join ws server");
    assert_eq!(processed, 4);

    // 1. Echoed outbound transition did NOT trigger Stop Ticket, and title metadata still synced.
    assert!(store.get_ticket_stop(&org, &tkt_echo.id).is_none());
    assert_eq!(
        store.list_executions_for_ticket(&org, &tkt_echo.id)[0].outcome(),
        ExecutionOutcome::Running
    );
    assert_eq!(
        store.get_ticket_sync(&org, &tkt_echo.id).unwrap().title,
        "Echoed title update"
    );

    // 2. External stage move out of InProgress triggered Stop Ticket + local stage update to Ready.
    assert!(store.get_ticket_stop(&org, &tkt_move.id).is_some());
    let move_exec = &store.list_executions_for_ticket(&org, &tkt_move.id)[0];
    assert_eq!(move_exec.outcome(), ExecutionOutcome::Cancelling);
    assert_eq!(move_exec.stop_requested(), Some(StopScope::Ticket));
    assert_eq!(
        store
            .get_ticket_sync(&org, &tkt_move.id)
            .unwrap()
            .workflow
            .stage(),
        TicketStage::Ready
    );
    assert!(external_stops.iter().any(|s| {
        s.ticket_id == tkt_move.id
            && matches!(
                s.reason,
                ExternalStopReason::StageMovedOutOfInProgress {
                    previous: TicketStage::InProgress,
                    observed: TicketStage::Ready,
                    ..
                }
            )
    }));

    // 3. External delegate reassignment mid-run triggered Stop Ticket.
    assert!(store.get_ticket_stop(&org, &tkt_delegate.id).is_some());
    assert_eq!(
        store.list_executions_for_ticket(&org, &tkt_delegate.id)[0].outcome(),
        ExecutionOutcome::Cancelling
    );
    assert!(external_stops.iter().any(|s| {
        s.ticket_id == tkt_delegate.id
            && matches!(s.reason, ExternalStopReason::DelegateReassigned { .. })
    }));

    // 4. External assignee reassignment mid-run triggered Stop Ticket.
    assert!(store.get_ticket_stop(&org, &tkt_assignee.id).is_some());
    assert_eq!(
        store.list_executions_for_ticket(&org, &tkt_assignee.id)[0].outcome(),
        ExecutionOutcome::Cancelling
    );
    assert!(external_stops.iter().any(|s| {
        s.ticket_id == tkt_assignee.id
            && matches!(s.reason, ExternalStopReason::AssigneeReassigned { .. })
    }));
}

#[tokio::test]
async fn outage_pauses_dispatch_buffers_coalesced_mutations_and_reconciles_conflicts_on_reconnect()
{
    let graphql = Arc::new(InMemoryLinearGraphqlClient::new());
    let store = Arc::new(InMemorySyncStore::new());
    graphql.set_team_states("lin-team-outage", standard_five_states());

    let (notif_tx, mut notif_rx) = mpsc::channel(32);
    let cfg = LinearSyncConfig {
        outage_queue_capacity: 2,
        outage_overflow_policy: OutageOverflowPolicy::RejectNew,
        catchup_overlap: Duration::from_secs(5),
        ..Default::default()
    };
    let engine = LinearSyncEngine::new(cfg, Arc::clone(&graphql), Arc::clone(&store))
        .expect("engine")
        .with_notifications(notif_tx);

    let org = OrgId::new("org_1").unwrap();
    let team = TeamId::new("team_outage").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-outage", None)
        .await
        .expect("enroll");

    assert_eq!(engine.health(), SyncHealth::Healthy);
    assert!(engine.can_dispatch_new_work());

    let pre_outage_ts = Utc::now() - ChronoDuration::seconds(2);
    let tkt_inflight = make_ticket(
        &org,
        "tkt_inflight",
        Some("lin-inflight"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    let tkt_buffered = make_ticket(
        &org,
        "tkt_buffered",
        Some("lin-buffered"),
        TicketStage::Backlog,
        TicketKind::Code,
    );
    let tkt_conflict = make_ticket(
        &org,
        "tkt_conflict",
        Some("lin-conflict"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    let tkt_overflow = make_ticket(
        &org,
        "tkt_overflow",
        Some("lin-overflow"),
        TicketStage::Backlog,
        TicketKind::Code,
    );
    for t in [&tkt_inflight, &tkt_buffered, &tkt_conflict, &tkt_overflow] {
        store.insert_ticket(t.clone());
    }
    store.insert_execution(make_running_execution(
        &org,
        "exec_inflight",
        "tkt_inflight",
    ));
    store.insert_execution(make_running_execution(
        &org,
        "exec_conflict",
        "tkt_conflict",
    ));

    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-inflight".into(),
        team_id: Some("lin-team-outage".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: Some("In Progress".into()),
        state_type: Some("started".into()),
        assignee_id: None,
        delegate_id: None,
        title: Some("Inflight".into()),
        description: Some("Initial description".into()),
        updated_at: pre_outage_ts,
    });
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-buffered".into(),
        team_id: Some("lin-team-outage".into()),
        project_id: None,
        state_id: Some("st-backlog".into()),
        state_name: Some("Backlog".into()),
        state_type: Some("backlog".into()),
        assignee_id: None,
        delegate_id: None,
        title: Some("Buffered".into()),
        description: Some("Initial description".into()),
        updated_at: pre_outage_ts,
    });
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-conflict".into(),
        team_id: Some("lin-team-outage".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: Some("In Progress".into()),
        state_type: Some("started".into()),
        assignee_id: None,
        delegate_id: None,
        title: Some("Conflict".into()),
        description: Some("Initial description".into()),
        updated_at: pre_outage_ts,
    });

    // Simulate Linear outage: transient transport error automatically marks sync Degraded
    // and buffers the first mutation, pausing new dispatch admission without stopping in-flight runs.
    graphql.set_outage(Some("connection reset by peer"));
    let first_out = engine
        .push_stage_transition(&org, &team, &tkt_buffered.id, TicketStage::Ready)
        .await
        .expect("buffer after transient outage");
    assert!(matches!(
        first_out,
        OutboundSyncOutcome::BufferedAfterTransientFailure {
            stage: TicketStage::Ready,
            coalesced: false,
            ..
        }
    ));
    assert_eq!(engine.health(), SyncHealth::Degraded);
    assert!(!engine.can_dispatch_new_work());
    assert_eq!(engine.buffered_outbound_count(), 1);

    // Already-authorized in-flight execution must NOT be stopped by a transport outage.
    assert!(store.get_ticket_stop(&org, &tkt_inflight.id).is_none());
    assert_eq!(
        store.list_executions_for_ticket(&org, &tkt_inflight.id)[0].outcome(),
        ExecutionOutcome::Running
    );

    // Second local transition on the same ticket coalesces in-place (still 1 queue slot!).
    let coalesced_out = engine
        .push_stage_transition(&org, &team, &tkt_buffered.id, TicketStage::InProgress)
        .await
        .expect("coalesce buffered mutation");
    assert!(matches!(
        coalesced_out,
        OutboundSyncOutcome::BufferedDuringOutage {
            stage: TicketStage::InProgress,
            coalesced: true,
            ..
        }
    ));
    assert_eq!(engine.buffered_outbound_count(), 1);

    // Local transition on `tkt_conflict` fills slot 2 of 2 (`InProgress -> InReview`).
    let conflict_buf = engine
        .push_stage_transition(&org, &team, &tkt_conflict.id, TicketStage::InReview)
        .await
        .expect("buffer conflict ticket");
    assert!(matches!(
        conflict_buf,
        OutboundSyncOutcome::BufferedDuringOutage {
            stage: TicketStage::InReview,
            coalesced: false,
            ..
        }
    ));
    assert_eq!(engine.buffered_outbound_count(), 2);

    // Third distinct ticket hits bounded capacity (2) under RejectNew backpressure policy.
    let overflow_err = engine
        .push_stage_transition(&org, &team, &tkt_overflow.id, TicketStage::Ready)
        .await
        .expect_err("bounded outage queue must reject overflow");
    assert!(matches!(
        overflow_err,
        LinearBidirectionalError::OutageQueueFull { capacity: 2 }
    ));

    // Meanwhile during the outage, a human externally moves `lin-conflict` to Backlog in Linear!
    let outage_external_ts = Utc::now();
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-conflict".into(),
        team_id: Some("lin-team-outage".into()),
        project_id: None,
        state_id: Some("st-backlog".into()),
        state_name: Some("Backlog".into()),
        state_type: Some("backlog".into()),
        assignee_id: None,
        delegate_id: None,
        title: Some("Conflict".into()),
        description: Some("Initial description".into()),
        updated_at: outage_external_ts,
    });

    // Restore Linear connectivity and run reconnect reconciliation.
    graphql.set_outage(None::<String>);
    let report = engine
        .reconcile_after_reconnect(Some(pre_outage_ts))
        .await
        .expect("reconcile after reconnect");

    assert_eq!(engine.health(), SyncHealth::Healthy);
    assert!(engine.can_dispatch_new_work());
    assert_eq!(engine.buffered_outbound_count(), 0);

    // 1. `tkt_buffered` flushed cleanly (coalesced Backlog -> InProgress pushed once!).
    assert_eq!(report.outbound_flushed, 1);
    assert_eq!(
        graphql
            .get_issue_sync("lin-buffered")
            .unwrap()
            .state_id
            .as_deref(),
        Some("st-in-progress")
    );

    // 2. `tkt_conflict` detected the external edit during the outage, preserved Linear's Backlog
    //    state instead of overwriting it, reconciled local state to Backlog, and triggered Stop Ticket!
    assert_eq!(report.conflicts.len(), 1);
    assert_eq!(report.conflicts[0].ticket_id, tkt_conflict.id);
    assert_eq!(report.conflicts[0].buffered_target, TicketStage::InReview);
    assert_eq!(
        report.conflicts[0].external_stage,
        Some(TicketStage::Backlog)
    );
    assert!(report.conflicts[0].external_stop.is_some());
    assert_eq!(
        graphql
            .get_issue_sync("lin-conflict")
            .unwrap()
            .state_id
            .as_deref(),
        Some("st-backlog")
    );
    assert_eq!(
        store
            .get_ticket_sync(&org, &tkt_conflict.id)
            .unwrap()
            .workflow
            .stage(),
        TicketStage::Backlog
    );
    assert!(store.get_ticket_stop(&org, &tkt_conflict.id).is_some());
    assert_eq!(
        store.list_executions_for_ticket(&org, &tkt_conflict.id)[0].outcome(),
        ExecutionOutcome::Cancelling
    );

    // 3. `tkt_inflight` remained running undisturbed throughout outage and recovery.
    assert!(store.get_ticket_stop(&org, &tkt_inflight.id).is_none());
    assert_eq!(
        store.list_executions_for_ticket(&org, &tkt_inflight.id)[0].outcome(),
        ExecutionOutcome::Running
    );

    // Verify health transition notifications observed Healthy -> Degraded -> Reconciling -> Healthy.
    let mut health_transitions = Vec::new();
    let mut saw_conflict_notif = false;
    while let Ok(notif) = notif_rx.try_recv() {
        match notif {
            SyncNotification::HealthChanged {
                previous, current, ..
            } => health_transitions.push((previous, current)),
            SyncNotification::OutageConflictDetected { ticket_id, .. }
                if ticket_id == tkt_conflict.id =>
            {
                saw_conflict_notif = true;
            }
            _ => {}
        }
    }
    assert!(saw_conflict_notif);
    assert_eq!(
        health_transitions,
        vec![
            (SyncHealth::Healthy, SyncHealth::Degraded),
            (SyncHealth::Degraded, SyncHealth::Reconciling),
            (SyncHealth::Reconciling, SyncHealth::Healthy),
        ]
    );
}

#[tokio::test]
async fn code_ticket_external_jump_to_done_still_triggers_stop_ticket_without_bypassing_review_gate()
 {
    let graphql = Arc::new(InMemoryLinearGraphqlClient::new());
    let store = Arc::new(InMemorySyncStore::new());
    graphql.set_team_states("lin-team-gate", standard_five_states());

    let engine = LinearSyncEngine::new(
        LinearSyncConfig::default(),
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine");
    let org = OrgId::new("org_1").unwrap();
    let team = TeamId::new("team_gate").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-gate", None)
        .await
        .expect("enroll");

    let tkt = make_ticket(
        &org,
        "tkt_code_gate",
        Some("lin-code-gate"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    store.insert_ticket(tkt.clone());
    store.insert_execution(make_running_execution(&org, "exec_gate", "tkt_code_gate"));

    let now = Utc::now();
    let external_done = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-code-gate",
            now,
        ),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-code-gate".into(),
        created_at: None,
        updated_at: now,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: now,
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-gate".into()),
            state_id: Some("st-done".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };

    let outcome = engine
        .handle_inbound_event(&external_done)
        .await
        .expect("handle external done");
    match outcome {
        InboundSyncOutcome::Applied {
            current_stage,
            external_stop,
            stage_update_rejected,
            ..
        } => {
            assert_eq!(current_stage, TicketStage::InProgress);
            assert!(external_stop.is_some());
            assert!(stage_update_rejected.is_some());
        }
        other => panic!("expected Applied with stop + rejection, got {other:?}"),
    }

    assert!(store.get_ticket_stop(&org, &tkt.id).is_some());
    assert_eq!(
        store.list_executions_for_ticket(&org, &tkt.id)[0].outcome(),
        ExecutionOutcome::Cancelling
    );
}

#[tokio::test]
async fn mismatched_name_single_root_envelope_resubscribe_recovers_live_observed_resource() {
    let t1 = "2026-06-01T10:00:00Z";
    let t2 = "2026-06-01T10:01:00Z";

    let http_router = Router::new().route(
        "/graphql",
        post(move |Json(body): Json<Value>| async move {
            let query = body
                .get("query")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if query.contains("DispatchCatchUpComments") {
                Json(json!({
                    "data": {
                        "comments": {
                            "pageInfo": { "hasNextPage": false, "endCursor": null },
                            "nodes": [
                                { "id": "cmt-recovered-from-mismatched-op", "createdAt": t2, "updatedAt": t2 }
                            ]
                        }
                    }
                }))
            } else if query.contains("DispatchCatchUpIssues") {
                Json(json!({
                    "data": {
                        "issues": {
                            "pageInfo": { "hasNextPage": false, "endCursor": null },
                            "nodes": []
                        }
                    }
                }))
            } else {
                Json(json!({
                    "data": {
                        "projects": {
                            "pageInfo": { "hasNextPage": false, "endCursor": null },
                            "nodes": []
                        }
                    }
                }))
            }
        }),
    );
    let http_base = spawn_http_mock(http_router).await;

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("addr");
    let ws_server = tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.expect("accept");
        let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
            .await
            .expect("upgrade");
        let _ = ws.next().await; // connection_init
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();
        let _ = ws.next().await; // subscribe

        // Deliver a live `Comment` envelope on a subscription whose root field name looks like
        // `issueEnvelope` (`ResourceKind::Issue`), then terminate with `Complete` to trigger an
        // in-session resubscribe.
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::Next {
                id: "custom-envelope".into(),
                payload: json!({
                    "data": {
                        "issueEnvelope": {
                            "action": "create",
                            "type": "Comment",
                            "data": {
                                "id": "cmt-live-1",
                                "createdAt": t1,
                                "updatedAt": t1
                            }
                        }
                    }
                }),
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::Complete {
                id: "custom-envelope".into(),
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

        let resub = ws.next().await.expect("resub").expect("frame");
        let resub_val: Value = serde_json::from_str(resub.to_text().unwrap()).unwrap();
        assert_eq!(resub_val["type"], "subscribe");

        while let Some(Ok(msg)) = ws.next().await {
            if matches!(msg, Message::Close(_)) {
                break;
            }
        }
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.http_url = format!("{http_base}/graphql");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.catchup_overlap = Duration::ZERO;

    let http_client = LinearHttpClient::new(
        cfg.http_url.clone(),
        cfg.auth.clone(),
        Duration::from_secs(5),
    )
    .expect("http");
    let ws_client = LinearSubscriptionClient::new(cfg).expect("ws");
    let (event_tx, mut event_rx) = mpsc::channel(8);
    let (cmd_tx, cmd_rx) = mpsc::channel(8);

    let runner = tokio::spawn(async move {
        ws_client
            .run_with_reconnect(
                vec![SubscriptionOperation::new(
                    "custom-envelope",
                    "subscription { issueEnvelope { action type data { id createdAt updatedAt } } }",
                )],
                event_tx,
                cmd_rx,
                None,
                Some(http_client),
                Some(0),
            )
            .await
            .expect("runner")
    });

    let live = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(live.resource, ResourceKind::Comment);
    assert_eq!(live.entity_id, "cmt-live-1");

    // Because live-observed `ResourceKind::Comment` was unioned into `inferred_resubscribe_resources`,
    // the in-session resubscribe triggers HTTP catch-up for `comments` too!
    let recovered = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("catchup comment recovered")
        .expect("event");
    assert_eq!(recovered.resource, ResourceKind::Comment);
    assert_eq!(recovered.entity_id, "cmt-recovered-from-mismatched-op");
    assert_eq!(recovered.source, EventSource::CatchUpQuery);

    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let metrics = runner.await.expect("join runner");
    ws_server.await.expect("join server");
    assert_eq!(metrics.connections_established, 1);
    assert_eq!(metrics.catchup_events_delivered, 1);
}

#[tokio::test]
async fn reqwest_graphql_client_hydrates_slim_inbound_events_and_reconciles_catchup_over_http() {
    let now = Utc::now();
    let now_str = now.to_rfc3339();
    let now_http = now_str.clone();

    let app = Router::new().route(
        "/graphql",
        post(move |Json(body): Json<Value>| {
            let ts = now_http.clone();
            async move {
                let query = body.get("query").and_then(Value::as_str).unwrap_or("");
                if query.contains("DispatchTeamWorkflowStates") {
                    Json(json!({
                        "data": {
                            "team": {
                                "id": "lin-team-http",
                                "states": {
                                    "nodes": [
                                        { "id": "st-b", "name": "Backlog", "type": "backlog", "position": 0.0 },
                                        { "id": "st-r", "name": "Ready", "type": "unstarted", "position": 1.0 },
                                        { "id": "st-p", "name": "In Progress", "type": "started", "position": 2.0 },
                                        { "id": "st-blk", "name": "Blocked", "type": "started", "position": 2.5 },
                                        { "id": "st-v", "name": "In Review", "type": "started", "position": 3.0 },
                                        { "id": "st-d", "name": "Done", "type": "completed", "position": 4.0 }
                                    ]
                                }
                            }
                        }
                    }))
                } else if query.contains("DispatchGetIssue") {
                    let id = body
                        .pointer("/variables/id")
                        .and_then(Value::as_str)
                        .unwrap_or("lin-slim");
                    Json(json!({
                        "data": {
                            "issue": {
                                "id": id,
                                "title": "Hydrated Title",
                                "description": "Hydrated Description",
                                "updatedAt": ts,
                                "team": { "id": "lin-team-http" },
                                "state": { "id": "st-r", "name": "Ready", "type": "unstarted" },
                                "assignee": null,
                                "delegate": null,
                                "project": null
                            }
                        }
                    }))
                } else if query.contains("DispatchCatchUpIssues") {
                    Json(json!({
                        "data": {
                            "issues": {
                                "pageInfo": { "hasNextPage": false, "endCursor": null },
                                "nodes": [
                                    {
                                        "id": "lin-catchup-http",
                                        "createdAt": ts,
                                        "updatedAt": ts,
                                        "team": { "id": "lin-team-http" },
                                        "state": { "id": "st-blk", "name": "Blocked", "type": "started" },
                                        "assignee": null,
                                        "delegate": null,
                                        "project": null
                                    }
                                ]
                            }
                        }
                    }))
                } else {
                    Json(json!({ "errors": [{ "message": "unexpected query" }] }))
                }
            }
        }),
    );
    let http_base = spawn_http_mock(app).await;

    let graphql = Arc::new(
        ReqwestLinearGraphqlClient::new(
            format!("{http_base}/graphql"),
            LinearAuth::personal_api_key(TEST_API_KEY),
            Duration::from_secs(5),
        )
        .expect("graphql client"),
    );
    let store = Arc::new(InMemorySyncStore::new());
    let engine = LinearSyncEngine::new(
        LinearSyncConfig::default(),
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine");

    let org = OrgId::new("org_1").unwrap();
    let team = TeamId::new("team_http").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-http", None)
        .await
        .expect("enroll");

    let tkt_slim = make_ticket(
        &org,
        "tkt_slim",
        Some("lin-slim"),
        TicketStage::Backlog,
        TicketKind::Code,
    );
    let tkt_catchup = make_ticket(
        &org,
        "tkt_catchup",
        Some("lin-catchup-http"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    store.insert_ticket(tkt_slim.clone());
    store.insert_ticket(tkt_catchup.clone());
    store.insert_execution(make_running_execution(
        &org,
        "exec_catchup_http",
        "tkt_catchup",
    ));

    // Slim subscription event omits `issue` fields -> engine hydrates via GraphQL `issue(id)`.
    let slim_event = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(ResourceKind::Issue, "lin-slim", now),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-slim".into(),
        created_at: None,
        updated_at: now,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: now,
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "updatedAt".into()],
        issue: None,
        comment: None,
        agent_session: None,
    };
    let outcome = engine
        .handle_inbound_event(&slim_event)
        .await
        .expect("hydrate slim event");
    assert!(matches!(
        outcome,
        InboundSyncOutcome::Applied {
            current_stage: TicketStage::Ready,
            metadata_updated: true,
            ..
        }
    ));
    let updated_slim = store.get_ticket_sync(&org, &tkt_slim.id).unwrap();
    assert_eq!(updated_slim.title, "Hydrated Title");
    assert_eq!(updated_slim.workflow.stage(), TicketStage::Ready);

    // Reconnect catch-up over HTTP GraphQL recovers external Blocked transition and triggers Stop Ticket.
    engine.mark_degraded("simulated reconnect");
    let report = engine
        .reconcile_after_reconnect(Some(now - ChronoDuration::seconds(1)))
        .await
        .expect("http catchup reconcile");
    assert_eq!(report.catchup_events_fetched, 1);
    assert_eq!(report.external_stops.len(), 1);
    assert_eq!(engine.health(), SyncHealth::Healthy);
    let blocked_ticket = store.get_ticket_sync(&org, &tkt_catchup.id).unwrap();
    assert_eq!(blocked_ticket.workflow.stage(), TicketStage::Blocked);
    assert_eq!(
        blocked_ticket.workflow.blocker().unwrap().prior_stage,
        TicketStage::InProgress
    );
    assert!(store.get_ticket_stop(&org, &tkt_catchup.id).is_some());
}

#[tokio::test]
async fn reconcile_isolates_permanent_errors_flushes_concurrent_reconciling_writes_and_never_wedges()
 {
    use async_trait::async_trait;

    struct GatedGraphql {
        inner: InMemoryLinearGraphqlClient,
        fail_permanently_issue: Option<String>,
        fail_catchup_permanently: Arc<std::sync::atomic::AtomicBool>,
        gate_issue: Option<String>,
        entered_gate: Arc<Notify>,
        release_gate: Arc<Notify>,
    }

    #[async_trait]
    impl LinearGraphqlClient for GatedGraphql {
        async fn list_team_workflow_states(
            &self,
            linear_team_id: &str,
        ) -> Result<Vec<LinearWorkflowState>, LinearBidirectionalError> {
            self.inner.list_team_workflow_states(linear_team_id).await
        }

        async fn create_workflow_state(
            &self,
            input: CreateWorkflowStateInput,
        ) -> Result<LinearWorkflowState, LinearBidirectionalError> {
            self.inner.create_workflow_state(input).await
        }

        async fn update_issue(
            &self,
            input: UpdateLinearIssueInput,
        ) -> Result<LinearIssueUpdateResult, LinearBidirectionalError> {
            self.inner.update_issue(input).await
        }

        async fn get_issue(
            &self,
            linear_issue_id: &str,
        ) -> Result<Option<LinearIssueSnapshot>, LinearBidirectionalError> {
            if self.fail_permanently_issue.as_deref() == Some(linear_issue_id) {
                return Err(LinearSyncError::GraphQl("Entity not found".into()).into());
            }
            if self.gate_issue.as_deref() == Some(linear_issue_id) {
                self.entered_gate.notify_one();
                self.release_gate.notified().await;
            }
            self.inner.get_issue(linear_issue_id).await
        }

        async fn fetch_catchup_issues(
            &self,
            since: chrono::DateTime<Utc>,
            limit: usize,
            max_pages: usize,
        ) -> Result<Vec<NormalizedLinearEvent>, LinearBidirectionalError> {
            if self
                .fail_catchup_permanently
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                return Err(LinearSyncError::GraphQl("schema error".into()).into());
            }
            self.inner
                .fetch_catchup_issues(since, limit, max_pages)
                .await
        }
    }

    let inner = InMemoryLinearGraphqlClient::new();
    inner.set_team_states("lin-team-rec", standard_five_states());
    let now = Utc::now() - ChronoDuration::seconds(10);
    for id in ["lin-good-1", "lin-good-2", "lin-bad"] {
        inner.upsert_issue(LinearIssueSnapshot {
            id: id.into(),
            team_id: Some("lin-team-rec".into()),
            project_id: None,
            state_id: Some("st-backlog".into()),
            state_name: Some("Backlog".into()),
            state_type: Some("backlog".into()),
            assignee_id: None,
            delegate_id: None,
            title: Some(id.into()),
            description: Some("Initial description".into()),
            updated_at: now,
        });
    }

    let entered_gate = Arc::new(Notify::new());
    let release_gate = Arc::new(Notify::new());
    let fail_catchup = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let graphql = Arc::new(GatedGraphql {
        inner: inner.clone(),
        fail_permanently_issue: Some("lin-bad".into()),
        fail_catchup_permanently: Arc::clone(&fail_catchup),
        gate_issue: Some("lin-good-1".into()),
        entered_gate: Arc::clone(&entered_gate),
        release_gate: Arc::clone(&release_gate),
    });
    let store = Arc::new(InMemorySyncStore::new());
    let engine = LinearSyncEngine::new(
        LinearSyncConfig::default(),
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine");
    let org = OrgId::new("org_1").unwrap();
    let team = TeamId::new("team_rec").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-rec", None)
        .await
        .expect("enroll");

    let tkt_bad = make_ticket(
        &org,
        "tkt_bad",
        Some("lin-bad"),
        TicketStage::Backlog,
        TicketKind::Code,
    );
    let tkt_good_1 = make_ticket(
        &org,
        "tkt_good_1",
        Some("lin-good-1"),
        TicketStage::Backlog,
        TicketKind::Code,
    );
    let tkt_good_2 = make_ticket(
        &org,
        "tkt_good_2",
        Some("lin-good-2"),
        TicketStage::Backlog,
        TicketKind::Code,
    );
    for t in [&tkt_bad, &tkt_good_1, &tkt_good_2] {
        store.insert_ticket(t.clone());
    }

    engine.mark_degraded("simulated disconnect");
    engine
        .push_stage_transition(&org, &team, &tkt_bad.id, TicketStage::Ready)
        .await
        .expect("buffer bad");
    engine
        .push_stage_transition(&org, &team, &tkt_good_1.id, TicketStage::Ready)
        .await
        .expect("buffer good 1");

    // 1. Non-transient catch-up failure must return health to Degraded (never wedge Reconciling)
    //    and preserve both buffered mutations!
    assert!(engine.reconcile_after_reconnect(Some(now)).await.is_err());
    assert_eq!(engine.health(), SyncHealth::Degraded);
    assert_eq!(engine.buffered_outbound_count(), 2);

    // 2. Allow catch-up to succeed; while Reconciling is paused on `lin-good-1`, enqueue
    //    `tkt_good_2` concurrently and verify ALL healthy items flush before Healthy!
    fail_catchup.store(false, std::sync::atomic::Ordering::SeqCst);
    let eng_reconcile = engine.clone();
    let rec_task = tokio::spawn(async move {
        eng_reconcile
            .reconcile_after_reconnect(Some(now))
            .await
            .expect("reconcile")
    });

    tokio::time::timeout(Duration::from_secs(5), entered_gate.notified())
        .await
        .expect("entered reconcile gate");
    assert_eq!(engine.health(), SyncHealth::Reconciling);

    // Buffer a new mutation WHILE reconciling.
    let during_rec = engine
        .push_stage_transition(&org, &team, &tkt_good_2.id, TicketStage::Ready)
        .await
        .expect("buffer during reconciling");
    assert!(matches!(
        during_rec,
        OutboundSyncOutcome::BufferedDuringOutage { .. }
    ));
    release_gate.notify_one();

    let report = rec_task.await.expect("join reconcile");
    assert_eq!(engine.health(), SyncHealth::Healthy);
    assert_eq!(engine.buffered_outbound_count(), 0);
    assert_eq!(report.permanent_failures.len(), 1);
    assert_eq!(report.permanent_failures[0].ticket_id, tkt_bad.id);
    assert_eq!(report.outbound_flushed, 2);
    assert_eq!(
        inner
            .get_issue_sync("lin-good-1")
            .unwrap()
            .state_id
            .as_deref(),
        Some("st-ready")
    );
    assert_eq!(
        inner
            .get_issue_sync("lin-good-2")
            .unwrap()
            .state_id
            .as_deref(),
        Some("st-ready")
    );
}

#[tokio::test]
async fn outbound_prevalidation_prevents_local_divergence_and_stale_or_rapid_echoes_are_safe() {
    let graphql = Arc::new(InMemoryLinearGraphqlClient::new());
    let store = Arc::new(InMemorySyncStore::new());
    graphql.set_team_states("lin-team-ord", standard_five_states());

    let (notif_tx, mut notif_rx) = mpsc::channel(32);
    let engine = LinearSyncEngine::new(
        LinearSyncConfig {
            outage_queue_capacity: 1,
            outage_overflow_policy: OutageOverflowPolicy::RejectNew,
            dispatch_actor_id: Some("app-dispatch".into()),
            ..Default::default()
        },
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine")
    .with_notifications(notif_tx);

    let org = OrgId::new("org_1").unwrap();
    let team = TeamId::new("team_ord").unwrap();
    let unmapped_team = TeamId::new("team_unmapped").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-ord", None)
        .await
        .expect("enroll");

    let tkt = make_ticket(
        &org,
        "tkt_ord",
        Some("lin-ord"),
        TicketStage::Ready,
        TicketKind::Code,
    );
    let tkt_overflow = make_ticket(
        &org,
        "tkt_ovf",
        Some("lin-ovf"),
        TicketStage::Backlog,
        TicketKind::Code,
    );
    store.insert_ticket(tkt.clone());
    store.insert_ticket(tkt_overflow.clone());
    store.insert_execution(make_running_execution(&org, "exec_ord", "tkt_ord"));
    let t0 = Utc::now() - ChronoDuration::seconds(10);
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-ord".into(),
        team_id: Some("lin-team-ord".into()),
        project_id: None,
        state_id: Some("st-ready".into()),
        state_name: Some("Todo".into()),
        state_type: Some("unstarted".into()),
        assignee_id: None,
        delegate_id: Some("app-dispatch".into()),
        title: Some("Original".into()),
        description: Some("Original desc".into()),
        updated_at: t0,
    });

    // 1. MissingStageMapping must NOT mutate the local ticket!
    let missing_err = engine
        .push_stage_transition(&org, &unmapped_team, &tkt.id, TicketStage::InProgress)
        .await
        .expect_err("missing mapping");
    assert!(matches!(
        missing_err,
        LinearBidirectionalError::MissingStageMapping { .. }
    ));
    assert_eq!(
        store
            .get_ticket_sync(&org, &tkt.id)
            .unwrap()
            .workflow
            .stage(),
        TicketStage::Ready
    );

    // 2. Rapid back-to-back outbound transitions (`Ready -> InProgress -> InReview`).
    let out1 = engine
        .push_stage_transition(&org, &team, &tkt.id, TicketStage::InProgress)
        .await
        .expect("push in progress");
    let t1 = match out1 {
        OutboundSyncOutcome::Pushed { updated_at, .. } => updated_at.unwrap(),
        other => panic!("expected Pushed, got {other:?}"),
    };
    let out2 = engine
        .push_stage_transition(&org, &team, &tkt.id, TicketStage::InReview)
        .await
        .expect("push in review");
    let t2 = match out2 {
        OutboundSyncOutcome::Pushed { updated_at, .. } => updated_at.unwrap(),
        other => panic!("expected Pushed, got {other:?}"),
    };

    // Delayed pre-write frame (`Ready` at t0 < t1) must be ignored as stale (no revert, no stop!).
    let stale_prewrite = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(ResourceKind::Issue, "lin-ord", t0),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-ord".into(),
        created_at: None,
        updated_at: t0,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-ord".into()),
            state_id: Some("st-ready".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    assert!(matches!(
        engine.handle_inbound_event(&stale_prewrite).await.unwrap(),
        InboundSyncOutcome::IgnoredStaleEvent { .. }
    ));

    // Delayed echo of first rapid transition (`InProgress` at t1 <= t2) must NOT revert InReview!
    let delayed_first_echo = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(ResourceKind::Issue, "lin-ord", t1),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-ord".into(),
        created_at: None,
        updated_at: t1,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-ord".into()),
            state_id: Some("st-in-progress".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    assert!(matches!(
        engine
            .handle_inbound_event(&delayed_first_echo)
            .await
            .unwrap(),
        InboundSyncOutcome::IgnoredStaleEvent { .. } | InboundSyncOutcome::SuppressedEcho { .. }
    ));
    assert_eq!(
        store
            .get_ticket_sync(&org, &tkt.id)
            .unwrap()
            .workflow
            .stage(),
        TicketStage::InReview
    );

    // Echo of second transition (`InReview` at t2) with explicit `description: null` suppresses
    // echo AND clears local description cleanly!
    let second_echo = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(ResourceKind::Issue, "lin-ord", t2),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-ord".into(),
        created_at: None,
        updated_at: t2,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec![
            "description".into(),
            "id".into(),
            "state".into(),
            "team".into(),
        ],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-ord".into()),
            state_id: Some("st-in-review".into()),
            description: None,
            has_description_field: true,
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    assert!(matches!(
        engine.handle_inbound_event(&second_echo).await.unwrap(),
        InboundSyncOutcome::SuppressedEcho { .. }
    ));
    assert_eq!(
        store.get_ticket_sync(&org, &tkt.id).unwrap().description,
        ""
    );
    assert!(store.get_ticket_stop(&org, &tkt.id).is_none());

    // 3. OutageQueueFull must NOT mutate the local ticket!
    engine.mark_degraded("outage");
    engine
        .push_stage_transition(&org, &team, &tkt.id, TicketStage::InProgress)
        .await
        .expect("fills slot 1/1");
    let ovf = engine
        .push_stage_transition(&org, &team, &tkt_overflow.id, TicketStage::Ready)
        .await
        .expect_err("slot full");
    assert!(matches!(
        ovf,
        LinearBidirectionalError::OutageQueueFull { capacity: 1 }
    ));
    assert_eq!(
        store
            .get_ticket_sync(&org, &tkt_overflow.id)
            .unwrap()
            .workflow
            .stage(),
        TicketStage::Backlog,
        "OutageQueueFull must leave local ticket workflow unmodified"
    );
    let _ = notif_rx.try_recv();
}

#[tokio::test]
async fn unmapped_canceled_state_deleted_issue_delegate_null_and_child_subtask_stop_work_cleanly() {
    let graphql = Arc::new(InMemoryLinearGraphqlClient::new());
    let store = Arc::new(InMemorySyncStore::new());
    graphql.set_team_states("lin-team-edge", standard_five_states());

    let cfg = LinearSyncConfig {
        dispatch_actor_id: Some("app-dispatch".into()),
        ..Default::default()
    };
    let engine =
        LinearSyncEngine::new(cfg, Arc::clone(&graphql), Arc::clone(&store)).expect("engine");
    let org = OrgId::new("org_1").unwrap();
    let team = TeamId::new("team_edge").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-edge", None)
        .await
        .expect("enroll");

    // 1. Parent ticket has active execution on a CHILD subtask -> external move to unmapped
    //    `Canceled` state must stop the child execution!
    let parent = make_ticket(
        &org,
        "tkt_parent",
        Some("lin-parent"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    let mut child = make_ticket(
        &org,
        "tkt_child",
        None,
        TicketStage::InProgress,
        TicketKind::Code,
    );
    child.parent_ticket_id = Some(parent.id.clone());
    store.insert_ticket(parent.clone());
    store.insert_ticket(child.clone());
    store.insert_execution(
        ExecutionRecord::from_persisted(
            ExecutionId::new("exec_child").unwrap(),
            org.clone(),
            ProjectId::new("proj_1").unwrap(),
            child.id.clone(),
            vec![parent.id.clone()],
            AgentId::new("agt_1").unwrap(),
            None,
            ExecutionOutcome::Running,
            None,
            None,
            None,
        )
        .unwrap(),
    );

    let t_cancel = Utc::now();
    let canceled_evt = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-parent",
            t_cancel,
        ),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-parent".into(),
        created_at: None,
        updated_at: t_cancel,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: t_cancel,
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-edge".into()),
            state_id: Some("st-canceled".into()),
            state_name: Some("Canceled".into()),
            state_type: Some("canceled".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    let cancel_out = engine
        .handle_inbound_event(&canceled_evt)
        .await
        .expect("handle canceled");
    assert!(matches!(
        cancel_out,
        InboundSyncOutcome::IgnoredUnmappedState {
            external_stop: Some(_),
            ..
        }
    ));
    assert_eq!(
        store.list_executions_for_ticket(&org, &child.id)[0].outcome(),
        ExecutionOutcome::Cancelling
    );

    // 2. Clearing delegate (`delegate: null`) on an active ticket triggers DelegateReassigned ONCE
    //    and does NOT re-fire on subsequent events despite `config.dispatch_actor_id` being set!
    let tkt_del = make_ticket(
        &org,
        "tkt_del",
        Some("lin-del"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    store.insert_ticket(tkt_del.clone());
    store.insert_execution(make_running_execution(&org, "exec_del", "tkt_del"));

    let t_d1 = Utc::now() + ChronoDuration::seconds(1);
    let unassign_evt = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(ResourceKind::Issue, "lin-del", t_d1),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-del".into(),
        created_at: None,
        updated_at: t_d1,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: t_d1,
        source: EventSource::Subscription,
        field_shape: vec![
            "delegate".into(),
            "id".into(),
            "state".into(),
            "team".into(),
        ],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-edge".into()),
            state_id: Some("st-in-progress".into()),
            delegate_id: None,
            has_delegate_field: true,
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    let first_unassign = engine
        .handle_inbound_event(&unassign_evt)
        .await
        .expect("first unassign");
    assert!(matches!(
        first_unassign,
        InboundSyncOutcome::Applied {
            external_stop: Some(_),
            ..
        }
    ));

    let t_d2 = t_d1 + ChronoDuration::seconds(1);
    let mut second_unassign_evt = unassign_evt;
    second_unassign_evt.updated_at = t_d2;
    second_unassign_evt.dedupe_key =
        NormalizedLinearEvent::build_dedupe_key(ResourceKind::Issue, "lin-del", t_d2);
    let second_unassign = engine
        .handle_inbound_event(&second_unassign_evt)
        .await
        .expect("second event after unassign");
    assert!(matches!(
        second_unassign,
        InboundSyncOutcome::Applied {
            external_stop: None,
            ..
        }
    ));

    // 3. Reconnect flush must NEVER overwrite remote `Canceled`, deleted issues, or reassigned
    //    delegates during an outage!
    let pre = Utc::now() - ChronoDuration::seconds(30);
    let tkt_c = make_ticket(
        &org,
        "tkt_out_cancel",
        Some("lin-out-cancel"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    let tkt_gone = make_ticket(
        &org,
        "tkt_out_gone",
        Some("lin-out-gone"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    let tkt_reassign = make_ticket(
        &org,
        "tkt_out_reassign",
        Some("lin-out-reassign"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    for t in [&tkt_c, &tkt_gone, &tkt_reassign] {
        store.insert_ticket(t.clone());
    }
    store.insert_execution(make_running_execution(&org, "exec_c", "tkt_out_cancel"));
    store.insert_execution(make_running_execution(&org, "exec_gone", "tkt_out_gone"));
    store.insert_execution(make_running_execution(
        &org,
        "exec_reassign",
        "tkt_out_reassign",
    ));

    engine.mark_degraded("outage");
    for t in [&tkt_c, &tkt_gone, &tkt_reassign] {
        engine
            .push_stage_transition(&org, &team, &t.id, TicketStage::InReview)
            .await
            .expect("buffer during outage");
    }

    // Remote state during outage:
    // - `lin-out-cancel` was moved to unmapped `Canceled`
    // - `lin-out-gone` was deleted (not present in mock Linear)
    // - `lin-out-reassign` kept `st-in-review` but delegate reassigned to `"human-x"`!
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-out-cancel".into(),
        team_id: Some("lin-team-edge".into()),
        project_id: None,
        state_id: Some("st-canceled".into()),
        state_name: Some("Canceled".into()),
        state_type: Some("canceled".into()),
        assignee_id: None,
        delegate_id: Some("app-dispatch".into()),
        title: Some("Canceled".into()),
        description: Some("Initial description".into()),
        updated_at: pre,
    });
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-out-reassign".into(),
        team_id: Some("lin-team-edge".into()),
        project_id: None,
        state_id: Some("st-in-review".into()),
        state_name: Some("In Review".into()),
        state_type: Some("started".into()),
        assignee_id: None,
        delegate_id: Some("human-x".into()),
        title: Some("Reassigned".into()),
        description: Some("Initial description".into()),
        updated_at: pre,
    });

    // Reconcile with a future catchup watermark so all 3 are evaluated by the flush path directly.
    let report = engine
        .reconcile_after_reconnect(Some(Utc::now() + ChronoDuration::seconds(60)))
        .await
        .expect("reconcile");
    assert_eq!(report.outbound_flushed, 0);
    assert_eq!(report.conflicts.len(), 3);
    assert!(report.conflicts.iter().any(|c| {
        c.ticket_id == tkt_c.id
            && matches!(c.reason, OutageConflictReason::MovedToUnmappedState { .. })
    }));
    assert!(report.conflicts.iter().any(|c| {
        c.ticket_id == tkt_gone.id && matches!(c.reason, OutageConflictReason::RemoteIssueMissing)
    }));
    assert!(report.conflicts.iter().any(|c| {
        c.ticket_id == tkt_reassign.id
            && matches!(c.reason, OutageConflictReason::AssignmentReassigned { .. })
    }));
    // `lin-out-cancel` MUST still be `st-canceled` (never resurrected!).
    assert_eq!(
        graphql
            .get_issue_sync("lin-out-cancel")
            .unwrap()
            .state_id
            .as_deref(),
        Some("st-canceled")
    );
    assert_eq!(
        store.list_executions_for_ticket(&org, &tkt_c.id)[0].outcome(),
        ExecutionOutcome::Cancelling
    );
    assert_eq!(
        store.list_executions_for_ticket(&org, &tkt_gone.id)[0].outcome(),
        ExecutionOutcome::Cancelling
    );
    assert_eq!(
        store.list_executions_for_ticket(&org, &tkt_reassign.id)[0].outcome(),
        ExecutionOutcome::Cancelling
    );
}

#[tokio::test]
async fn completion_gates_are_enforced_and_restart_rehydration_recovers_bindings_watermark_and_outbox()
 {
    let graphql = Arc::new(InMemoryLinearGraphqlClient::new());
    let store = Arc::new(InMemorySyncStore::new());
    graphql.set_team_states("lin-team-dur", standard_five_states());

    let engine1 = LinearSyncEngine::new(
        LinearSyncConfig::default(),
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine1");
    let org = OrgId::new("org_1").unwrap();
    let team = TeamId::new("team_dur").unwrap();
    engine1
        .enroll_team(org.clone(), team.clone(), "lin-team-dur", None)
        .await
        .expect("enroll");

    // 1. Completion gate enforcement: `push_stage_transition(..., Done)` MUST fail closed.
    let tkt_code = make_ticket(
        &org,
        "tkt_code_done",
        Some("lin-code-done"),
        TicketStage::InReview,
        TicketKind::Code,
    );
    let tkt_non_code = make_ticket(
        &org,
        "tkt_non_code_done",
        Some("lin-non-code-done"),
        TicketStage::InProgress,
        TicketKind::NonCode,
    );
    let tkt_rehydrate = make_ticket(
        &org,
        "tkt_rehydrate",
        Some("lin-rehydrate"),
        TicketStage::Backlog,
        TicketKind::Code,
    );
    for t in [&tkt_code, &tkt_non_code, &tkt_rehydrate] {
        store.insert_ticket(t.clone());
    }
    let pre_ts = Utc::now() - ChronoDuration::seconds(5);
    for (id, st) in [
        ("lin-code-done", "st-in-review"),
        ("lin-non-code-done", "st-in-progress"),
        ("lin-rehydrate", "st-backlog"),
    ] {
        graphql.upsert_issue(LinearIssueSnapshot {
            id: id.into(),
            team_id: Some("lin-team-dur".into()),
            project_id: None,
            state_id: Some(st.into()),
            state_name: None,
            state_type: None,
            assignee_id: None,
            delegate_id: None,
            title: Some(id.into()),
            description: Some("Initial description".into()),
            updated_at: pre_ts,
        });
    }

    assert!(matches!(
        engine1
            .push_stage_transition(&org, &team, &tkt_code.id, TicketStage::Done)
            .await,
        Err(LinearBidirectionalError::Workflow(
            WorkflowError::UseCompleteForDone
        ))
    ));
    // Inbound InReview -> Done also cannot bypass the review gate!
    let ext_done = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-code-done",
            Utc::now(),
        ),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-code-done".into(),
        created_at: None,
        updated_at: Utc::now(),
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-dur".into()),
            state_id: Some("st-done".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    assert!(matches!(
        engine1.handle_inbound_event(&ext_done).await.unwrap(),
        InboundSyncOutcome::Applied {
            current_stage: TicketStage::InReview,
            stage_update_rejected: Some(_),
            ..
        }
    ));

    // Validated Code completion succeeds through `push_complete_code_ticket`.
    let sha = GitCommitSha::parse("a".repeat(40)).unwrap();
    let pr = PullRequestRef::new(RepoIdentifier::parse("acme/dispatch").unwrap(), 13).unwrap();
    let policy = ReviewPolicy::default();
    let mut gate = ReviewGate::new(pr.clone(), "author", sha.clone(), policy).unwrap();
    gate.record_review_for_current_generation(
        ReviewRecord::new(
            ReviewId::new("rev_1").unwrap(),
            pr.clone(),
            "reviewer",
            sha.clone(),
            ReviewVerdict::Approve,
            1,
            "approved",
        )
        .unwrap(),
    )
    .unwrap();
    let code_done = engine1
        .push_complete_code_ticket(
            &org,
            &team,
            &tkt_code.id,
            &pr,
            &sha,
            policy,
            &gate,
            true,
            true,
        )
        .await
        .expect("complete code with gate");
    assert!(matches!(
        code_done,
        OutboundSyncOutcome::Pushed {
            stage: TicketStage::Done,
            ..
        }
    ));

    // Validated NonCode completion succeeds through `push_complete_non_code_ticket`.
    let non_code_done = engine1
        .push_complete_non_code_ticket(&org, &team, &tkt_non_code.id, true)
        .await
        .expect("complete non-code");
    assert!(matches!(
        non_code_done,
        OutboundSyncOutcome::Pushed {
            stage: TicketStage::Done,
            ..
        }
    ));

    // 2. Buffer an outage mutation on engine1, drop engine1 (simulating restart), rehydrate engine2.
    engine1.mark_degraded("pre-restart outage");
    engine1
        .push_stage_transition(&org, &team, &tkt_rehydrate.id, TicketStage::Ready)
        .await
        .expect("buffer before restart");
    drop(engine1);

    let engine2 = LinearSyncEngine::new(
        LinearSyncConfig::default(),
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine2");
    let rehydrated = engine2.rehydrate_from_store().await.expect("rehydrate");
    assert_eq!(rehydrated.team_bindings_loaded, 1);
    assert_eq!(rehydrated.outage_mutations_loaded, 1);
    assert!(rehydrated.watermark_loaded.is_some());
    assert_eq!(engine2.health(), SyncHealth::Degraded);
    assert!(!engine2.can_dispatch_new_work());

    let report = engine2
        .reconcile_after_reconnect(None)
        .await
        .expect("reconcile after restart");
    assert_eq!(report.outbound_flushed, 1);
    assert_eq!(engine2.health(), SyncHealth::Healthy);
    assert_eq!(
        graphql
            .get_issue_sync("lin-rehydrate")
            .unwrap()
            .state_id
            .as_deref(),
        Some("st-ready")
    );
}

type OutboxCommitGate = (Arc<Notify>, Arc<Notify>);

struct FaultySyncStore {
    inner: Arc<InMemorySyncStore>,
    fail_apply_steps_retryable_remaining: Arc<Mutex<usize>>,
    fail_apply_steps_conflict: Arc<Mutex<bool>>,
    fail_set_ticket_stop_remaining: Arc<Mutex<usize>>,
    fail_delete_outbox_remaining: Arc<Mutex<usize>>,
    pause_outbox_commit: Arc<Mutex<Option<OutboxCommitGate>>>,
}

impl FaultySyncStore {
    fn new(inner: Arc<InMemorySyncStore>) -> Self {
        Self {
            inner,
            fail_apply_steps_retryable_remaining: Arc::new(Mutex::new(0)),
            fail_apply_steps_conflict: Arc::new(Mutex::new(false)),
            fail_set_ticket_stop_remaining: Arc::new(Mutex::new(0)),
            fail_delete_outbox_remaining: Arc::new(Mutex::new(0)),
            pause_outbox_commit: Arc::new(Mutex::new(None)),
        }
    }
}

#[async_trait::async_trait]
impl SyncStore for FaultySyncStore {
    async fn replace_team_mappings(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        mappings: &[LinearTeamStatusMapping],
    ) -> Result<(), DbError> {
        self.inner
            .replace_team_mappings(org_id, team_id, mappings)
            .await
    }

    async fn upsert_mapping(&self, mapping: &LinearTeamStatusMapping) -> Result<(), DbError> {
        self.inner.upsert_mapping(mapping).await
    }

    async fn list_team_mappings(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
    ) -> Result<Vec<LinearTeamStatusMapping>, DbError> {
        self.inner.list_team_mappings(org_id, team_id).await
    }

    async fn find_mapping_by_stage(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        stage: TicketStage,
    ) -> Result<Option<LinearTeamStatusMapping>, DbError> {
        self.inner
            .find_mapping_by_stage(org_id, team_id, stage)
            .await
    }

    async fn find_mapping_by_linear_state(
        &self,
        org_id: &OrgId,
        team_id: &TeamId,
        linear_state_id: &str,
    ) -> Result<Option<LinearTeamStatusMapping>, DbError> {
        self.inner
            .find_mapping_by_linear_state(org_id, team_id, linear_state_id)
            .await
    }

    async fn save_team_binding(&self, binding: &TeamBindingRecord) -> Result<(), DbError> {
        self.inner.save_team_binding(binding).await
    }

    async fn save_team_enrollment(
        &self,
        binding: &TeamBindingRecord,
        mappings: &[LinearTeamStatusMapping],
    ) -> Result<(), DbError> {
        self.inner.save_team_enrollment(binding, mappings).await
    }

    async fn list_team_bindings(&self) -> Result<Vec<TeamBindingRecord>, DbError> {
        self.inner.list_team_bindings().await
    }

    async fn save_issue_watermark(&self, watermark: chrono::DateTime<Utc>) -> Result<(), DbError> {
        self.inner.save_issue_watermark(watermark).await
    }

    async fn load_issue_watermark(&self) -> Result<Option<chrono::DateTime<Utc>>, DbError> {
        self.inner.load_issue_watermark().await
    }

    async fn upsert_outage_mutation(
        &self,
        mutation: &BufferedOutboundMutation,
    ) -> Result<(), DbError> {
        self.inner.upsert_outage_mutation(mutation).await
    }

    async fn delete_outage_mutation(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<(), DbError> {
        {
            let mut rem = self.fail_delete_outbox_remaining.lock().unwrap();
            if *rem > 0 {
                *rem -= 1;
                return Err(DbError::Retryable("simulated delete outbox failure".into()));
            }
        }
        self.inner.delete_outage_mutation(org_id, ticket_id).await
    }

    async fn list_outage_mutations(&self) -> Result<Vec<BufferedOutboundMutation>, DbError> {
        self.inner.list_outage_mutations().await
    }

    async fn get_ticket(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<Option<TicketRecord>, DbError> {
        self.inner.get_ticket(org_id, ticket_id).await
    }

    async fn get_ticket_by_linear_issue_id(
        &self,
        org_id: &OrgId,
        linear_issue_id: &str,
    ) -> Result<Option<TicketRecord>, DbError> {
        self.inner
            .get_ticket_by_linear_issue_id(org_id, linear_issue_id)
            .await
    }

    async fn update_ticket_workflow(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        workflow: &TicketWorkflow,
    ) -> Result<bool, DbError> {
        self.inner
            .update_ticket_workflow(org_id, ticket_id, workflow)
            .await
    }

    async fn apply_ticket_workflow_steps(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        steps: &[TicketWorkflow],
    ) -> Result<bool, DbError> {
        if *self.fail_apply_steps_conflict.lock().unwrap() {
            return Err(DbError::Conflict("simulated non-retryable conflict".into()));
        }
        {
            let mut rem = self.fail_apply_steps_retryable_remaining.lock().unwrap();
            if *rem > 0 {
                *rem -= 1;
                return Err(DbError::Retryable(
                    "simulated serialization conflict".into(),
                ));
            }
        }
        self.inner
            .apply_ticket_workflow_steps(org_id, ticket_id, steps)
            .await
    }

    async fn apply_ticket_workflow_steps_with_outbox(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        steps: &[TicketWorkflow],
        mutation: &BufferedOutboundMutation,
    ) -> Result<bool, DbError> {
        let gate = self.pause_outbox_commit.lock().unwrap().take();
        if let Some((entered, release)) = gate {
            entered.notify_one();
            release.notified().await;
        }
        self.inner
            .apply_ticket_workflow_steps_with_outbox(org_id, ticket_id, steps, mutation)
            .await
    }

    async fn update_ticket_metadata(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        title: Option<&str>,
        description: Option<&str>,
    ) -> Result<bool, DbError> {
        self.inner
            .update_ticket_metadata(org_id, ticket_id, title, description)
            .await
    }

    async fn assign_ticket_agent(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        agent_id: Option<&AgentId>,
    ) -> Result<bool, DbError> {
        self.inner
            .assign_ticket_agent(org_id, ticket_id, agent_id)
            .await
    }

    async fn has_active_execution(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
    ) -> Result<bool, DbError> {
        self.inner.has_active_execution(org_id, ticket_id).await
    }

    async fn set_ticket_stop(
        &self,
        org_id: &OrgId,
        ticket_id: &TicketId,
        control: &StopControl,
    ) -> Result<u64, DbError> {
        {
            let mut rem = self.fail_set_ticket_stop_remaining.lock().unwrap();
            if *rem > 0 {
                *rem -= 1;
                return Err(DbError::Retryable("simulated stop DB failure".into()));
            }
        }
        self.inner.set_ticket_stop(org_id, ticket_id, control).await
    }
}

#[tokio::test]
async fn reconcile_waits_for_in_flight_reservations_preserves_outbox_on_db_error_and_rehydrates_over_capacity()
 {
    let graphql = Arc::new(InMemoryLinearGraphqlClient::new());
    let mem_store = Arc::new(InMemorySyncStore::new());
    let store = Arc::new(FaultySyncStore::new(Arc::clone(&mem_store)));
    graphql.set_team_states("lin-team-r2", standard_five_states());

    let engine = LinearSyncEngine::new(
        LinearSyncConfig::default(),
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine");
    let org = OrgId::new("org_1").unwrap();
    let team = TeamId::new("team_r2").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-r2", None)
        .await
        .expect("enroll");

    let tkt_res = make_ticket(
        &org,
        "tkt_res_wait",
        Some("lin-res-wait"),
        TicketStage::Backlog,
        TicketKind::Code,
    );
    let tkt_err = make_ticket(
        &org,
        "tkt_db_err",
        Some("lin-db-err"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    mem_store.insert_ticket(tkt_res.clone());
    mem_store.insert_ticket(tkt_err.clone());
    mem_store.insert_execution(make_running_execution(&org, "exec_db_err", "tkt_db_err"));

    let t0 = Utc::now() - ChronoDuration::seconds(10);
    for (id, st) in [
        ("lin-res-wait", "st-backlog"),
        ("lin-db-err", "st-in-progress"),
    ] {
        graphql.upsert_issue(LinearIssueSnapshot {
            id: id.into(),
            team_id: Some("lin-team-r2".into()),
            project_id: None,
            state_id: Some(st.into()),
            state_name: None,
            state_type: None,
            assignee_id: None,
            delegate_id: None,
            title: Some(id.into()),
            description: None,
            updated_at: t0,
        });
    }

    // 1. Hold an outbound reservation mid-DB-commit while `reconcile_after_reconnect` runs with an
    //    empty queue: reconcile MUST wait for the reservation instead of flipping Healthy early.
    engine.mark_degraded("outage for reservation race");
    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    *store.pause_outbox_commit.lock().unwrap() = Some((Arc::clone(&entered), Arc::clone(&release)));

    let eng_writer = engine.clone();
    let org_w = org.clone();
    let team_w = team.clone();
    let tkt_res_id = tkt_res.id.clone();
    let writer_task = tokio::spawn(async move {
        eng_writer
            .push_stage_transition(&org_w, &team_w, &tkt_res_id, TicketStage::Ready)
            .await
    });
    entered.notified().await;

    // Now the reservation is active while `outage_queue` is empty! Start reconcile concurrently.
    let eng_rec = engine.clone();
    let rec_task = tokio::spawn(async move { eng_rec.reconcile_after_reconnect(None).await });

    // Give reconcile time to finish catch-up and park on the pending reservation.
    tokio::time::sleep(Duration::from_millis(40)).await;
    assert_eq!(
        engine.health(),
        SyncHealth::Reconciling,
        "reconcile must NOT flip Healthy while a reservation is in flight"
    );

    // Release the writer's DB commit -> reconcile must wake up, flush lin-res-wait, and become Healthy!
    release.notify_one();
    let writer_res = writer_task.await.unwrap().expect("writer buffered");
    assert!(matches!(
        writer_res,
        OutboundSyncOutcome::BufferedDuringOutage {
            stage: TicketStage::Ready,
            ..
        }
    ));
    let rec_report = rec_task.await.unwrap().expect("reconcile completed");
    assert_eq!(rec_report.outbound_flushed, 1);
    assert_eq!(engine.health(), SyncHealth::Healthy);
    assert_eq!(engine.buffered_outbound_count(), 0);
    assert_eq!(
        graphql
            .get_issue_sync("lin-res-wait")
            .unwrap()
            .state_id
            .as_deref(),
        Some("st-ready")
    );

    // 2. Transient DB error during conflict `set_ticket_stop` preserves outbox in memory AND DB
    //    so retry still triggers Stop Ticket and cleans up outbox.
    engine.mark_degraded("outage for db-error retention");
    engine
        .push_stage_transition(&org, &team, &tkt_err.id, TicketStage::InReview)
        .await
        .expect("buffer during outage");
    // Simulate remote issue deleted during outage so flush hits the missing-issue stop branch.
    graphql.remove_issue("lin-db-err");
    *store.fail_set_ticket_stop_remaining.lock().unwrap() = 1;

    let first_err = engine.reconcile_after_reconnect(None).await;
    assert!(first_err.is_err());
    assert_eq!(engine.health(), SyncHealth::Degraded);
    assert_eq!(engine.buffered_outbound_count(), 1);
    assert_eq!(mem_store.list_outage_mutations().await.unwrap().len(), 1);

    // Retry reconcile: stop succeeds, outbox is cleaned up, and health becomes Healthy.
    let retry_report = engine
        .reconcile_after_reconnect(None)
        .await
        .expect("retry reconcile succeeds");
    assert_eq!(retry_report.conflicts.len(), 1);
    assert_eq!(retry_report.external_stops.len(), 1);
    assert_eq!(engine.health(), SyncHealth::Healthy);
    assert_eq!(engine.buffered_outbound_count(), 0);
    assert!(mem_store.list_outage_mutations().await.unwrap().is_empty());
    assert!(mem_store.get_ticket_stop(&org, &tkt_err.id).is_some());

    // 3. Startup rehydration with MORE durable outbox rows than `outage_queue_capacity` under
    //    `RejectNew` loads every row safely and marks health Degraded.
    for i in 1..=3 {
        let tid = TicketId::new(format!("tkt_rehyd_{i}")).unwrap();
        let lid = format!("lin-rehyd-{i}");
        mem_store.insert_ticket(make_ticket(
            &org,
            tid.as_str(),
            Some(&lid),
            TicketStage::Ready,
            TicketKind::Code,
        ));
        graphql.upsert_issue(LinearIssueSnapshot {
            id: lid.clone(),
            team_id: Some("lin-team-r2".into()),
            project_id: None,
            state_id: Some("st-backlog".into()),
            state_name: None,
            state_type: None,
            assignee_id: None,
            delegate_id: None,
            title: Some(lid.clone()),
            description: None,
            updated_at: t0,
        });
        mem_store
            .upsert_outage_mutation(&BufferedOutboundMutation {
                org_id: org.clone(),
                team_id: team.clone(),
                ticket_id: tid,
                linear_issue_id: lid,
                target_stage: TicketStage::Ready,
                target_linear_state_id: "st-ready".into(),
                expected_prior_stage: Some(TicketStage::Backlog),
                had_active_execution: false,
                enqueued_at: Utc::now(),
                coalesced_count: 0,
            })
            .await
            .unwrap();
    }

    let tight_engine = LinearSyncEngine::new(
        LinearSyncConfig {
            outage_queue_capacity: 1,
            outage_overflow_policy: OutageOverflowPolicy::RejectNew,
            ..LinearSyncConfig::default()
        },
        Arc::clone(&graphql),
        Arc::clone(&mem_store),
    )
    .expect("tight engine");
    let rehyd = tight_engine
        .rehydrate_from_store()
        .await
        .expect("rehydrate over capacity must succeed");
    assert_eq!(rehyd.outage_mutations_loaded, 3);
    assert_eq!(tight_engine.buffered_outbound_count(), 3);
    assert_eq!(tight_engine.health(), SyncHealth::Degraded);
    assert!(!tight_engine.can_dispatch_new_work());

    let flush_all = tight_engine
        .reconcile_after_reconnect(None)
        .await
        .expect("flush all rehydrated entries");
    assert_eq!(flush_all.outbound_flushed, 3);
    assert_eq!(tight_engine.health(), SyncHealth::Healthy);
    assert!(mem_store.list_outage_mutations().await.unwrap().is_empty());
}

#[tokio::test]
async fn healthy_post_graphql_db_failure_repairs_without_false_stop_and_non_retryable_cancels_echo()
{
    let graphql = Arc::new(InMemoryLinearGraphqlClient::new());
    let mem_store = Arc::new(InMemorySyncStore::new());
    let store = Arc::new(FaultySyncStore::new(Arc::clone(&mem_store)));
    graphql.set_team_states("lin-team-db", standard_five_states());

    let engine = LinearSyncEngine::new(
        LinearSyncConfig::default(),
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine");
    let org = OrgId::new("org_1").unwrap();
    let team = TeamId::new("team_db").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-db", None)
        .await
        .expect("enroll");

    let tkt_retry = make_ticket(
        &org,
        "tkt_retry_ok",
        Some("lin-retry-ok"),
        TicketStage::Backlog,
        TicketKind::Code,
    );
    let tkt_repair = make_ticket(
        &org,
        "tkt_repair_echo",
        Some("lin-repair-echo"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    let tkt_conflict = make_ticket(
        &org,
        "tkt_non_retry",
        Some("lin-non-retry"),
        TicketStage::Backlog,
        TicketKind::Code,
    );
    mem_store.insert_ticket(tkt_retry.clone());
    mem_store.insert_ticket(tkt_repair.clone());
    mem_store.insert_ticket(tkt_conflict.clone());
    mem_store.insert_execution(make_running_execution(
        &org,
        "exec_repair_echo",
        "tkt_repair_echo",
    ));

    let t0 = Utc::now() - ChronoDuration::seconds(5);
    for (id, st) in [
        ("lin-retry-ok", "st-backlog"),
        ("lin-repair-echo", "st-in-progress"),
        ("lin-non-retry", "st-backlog"),
    ] {
        graphql.upsert_issue(LinearIssueSnapshot {
            id: id.into(),
            team_id: Some("lin-team-db".into()),
            project_id: None,
            state_id: Some(st.into()),
            state_name: None,
            state_type: None,
            assignee_id: None,
            delegate_id: None,
            title: Some(id.into()),
            description: None,
            updated_at: t0,
        });
    }

    // 1. Single transient retryable DB failure recovers transparently on local retry.
    *store.fail_apply_steps_retryable_remaining.lock().unwrap() = 1;
    let pushed = engine
        .push_stage_transition(&org, &team, &tkt_retry.id, TicketStage::Ready)
        .await
        .expect("local retry recovers");
    assert!(matches!(
        pushed,
        OutboundSyncOutcome::Pushed {
            stage: TicketStage::Ready,
            ..
        }
    ));

    // 2. Persistent retryable DB failure exhausts local retries, keeps echo confirmed + records
    //    PendingLocalRepair, and when Linear's echo arrives it heals local DB WITHOUT false stop!
    *store.fail_apply_steps_retryable_remaining.lock().unwrap() = 5;
    let err = engine
        .push_stage_transition(&org, &team, &tkt_repair.id, TicketStage::InReview)
        .await;
    assert!(err.is_err());
    assert_eq!(
        mem_store
            .get_ticket_sync(&org, &tkt_repair.id)
            .unwrap()
            .workflow
            .stage(),
        TicketStage::InProgress
    );

    // Clear DB fault and deliver Linear's echo for InReview.
    *store.fail_apply_steps_retryable_remaining.lock().unwrap() = 0;
    let echo_ts = graphql
        .get_issue_sync("lin-repair-echo")
        .unwrap()
        .updated_at;
    let echo_event = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-repair-echo",
            echo_ts,
        ),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-repair-echo".into(),
        created_at: None,
        updated_at: echo_ts,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-db".into()),
            state_id: Some("st-in-review".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    let echo_out = engine
        .handle_inbound_event(&echo_event)
        .await
        .expect("echo repairs local state");
    assert!(matches!(
        echo_out,
        InboundSyncOutcome::SuppressedEcho {
            stage: TicketStage::InReview,
            ..
        }
    ));
    assert_eq!(
        mem_store
            .get_ticket_sync(&org, &tkt_repair.id)
            .unwrap()
            .workflow
            .stage(),
        TicketStage::InReview
    );
    assert!(
        mem_store.get_ticket_stop(&org, &tkt_repair.id).is_none(),
        "echo repair must NOT falsely trigger Stop Ticket"
    );

    // 3. Non-retryable DB failure cancels the pending echo marker so subsequent inbound events
    //    converge immediately instead of being suppressed as SuppressedEcho.
    *store.fail_apply_steps_conflict.lock().unwrap() = true;
    let conflict_err = engine
        .push_stage_transition(&org, &team, &tkt_conflict.id, TicketStage::Ready)
        .await;
    assert!(conflict_err.is_err());
    *store.fail_apply_steps_conflict.lock().unwrap() = false;

    let inbound_ts = graphql.get_issue_sync("lin-non-retry").unwrap().updated_at;
    let inbound_converge = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-non-retry",
            inbound_ts,
        ),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-non-retry".into(),
        created_at: None,
        updated_at: inbound_ts,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-db".into()),
            state_id: Some("st-ready".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    let converge_out = engine
        .handle_inbound_event(&inbound_converge)
        .await
        .expect("inbound converges after cancelled echo");
    assert!(matches!(
        converge_out,
        InboundSyncOutcome::Applied {
            current_stage: TicketStage::Ready,
            ..
        }
    ));
}

#[tokio::test]
async fn unmapped_state_stops_subtree_at_any_stage_outage_reassignment_refreshes_expectation_and_watermark_waits_for_success()
 {
    let graphql = Arc::new(InMemoryLinearGraphqlClient::new());
    let store = Arc::new(InMemorySyncStore::new());
    graphql.set_team_states("lin-team-sub", standard_five_states());

    let engine = LinearSyncEngine::new(
        LinearSyncConfig {
            dispatch_actor_id: Some("actor-dispatch-bot".into()),
            ..LinearSyncConfig::default()
        },
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine");
    let org = OrgId::new("org_1").unwrap();
    let team = TeamId::new("team_sub").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-sub", None)
        .await
        .expect("enroll");

    // 1. Parent ticket in Ready (NOT InProgress!) with an active running child subtask.
    let parent = make_ticket(
        &org,
        "tkt_parent_ready",
        Some("lin-parent-ready"),
        TicketStage::Ready,
        TicketKind::Code,
    );
    let mut child = make_ticket(
        &org,
        "tkt_child_running",
        None,
        TicketStage::InProgress,
        TicketKind::Code,
    );
    child.parent_ticket_id = Some(parent.id.clone());
    store.insert_ticket(parent.clone());
    store.insert_ticket(child.clone());
    let child_exec = ExecutionRecord::from_persisted(
        ExecutionId::new("exec_child_sub").unwrap(),
        org.clone(),
        ProjectId::new("proj_1").unwrap(),
        child.id.clone(),
        vec![parent.id.clone()],
        AgentId::new("agent_1").unwrap(),
        None,
        ExecutionOutcome::Running,
        None,
        None,
        None,
    )
    .unwrap();
    store.insert_execution(child_exec);

    // First verify an unenrolled-team event with a future timestamp does NOT advance watermark!
    let future_unenrolled_ts = Utc::now() + ChronoDuration::hours(1);
    let unenrolled_event = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-other-team",
            future_unenrolled_ts,
        ),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-other-team".into(),
        created_at: None,
        updated_at: future_unenrolled_ts,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-unenrolled".into()),
            state_id: Some("st-other".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    assert!(matches!(
        engine
            .handle_inbound_event(&unenrolled_event)
            .await
            .unwrap(),
        InboundSyncOutcome::IgnoredUnenrolledTeam { .. }
    ));
    assert!(engine.last_issue_watermark().is_none());
    assert!(store.load_issue_watermark().await.unwrap().is_none());

    // Now move the Ready parent to unmapped `st-canceled`: MUST stop the running child subtask!
    let cancel_ts = Utc::now();
    let cancel_event = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-parent-ready",
            cancel_ts,
        ),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-parent-ready".into(),
        created_at: None,
        updated_at: cancel_ts,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: cancel_ts,
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-sub".into()),
            state_id: Some("st-canceled".into()),
            state_name: Some("Canceled".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    let cancel_out = engine
        .handle_inbound_event(&cancel_event)
        .await
        .expect("handle cancel");
    assert!(matches!(
        cancel_out,
        InboundSyncOutcome::IgnoredUnmappedState {
            external_stop: Some(ref stop),
            ..
        } if matches!(
            stop.reason,
            ExternalStopReason::MovedToUnmappedState {
                previous: TicketStage::Ready,
                ..
            }
        )
    ));
    assert_eq!(
        store.list_executions_for_ticket(&org, &child.id)[0].outcome(),
        ExecutionOutcome::Cancelling
    );
    // Watermark advanced to `cancel_ts` (NOT `future_unenrolled_ts`).
    assert_eq!(engine.last_issue_watermark(), Some(cancel_ts));
    assert_eq!(store.load_issue_watermark().await.unwrap(), Some(cancel_ts));

    // 2. Outage delegate reassignment conflict when local ticket optimistically moved
    //    InProgress -> InReview refreshes `expected_assignments` so a subsequent event while the
    //    run is Cancelling does NOT re-trigger `DelegateReassigned`.
    let tkt_reassign = make_ticket(
        &org,
        "tkt_outage_reassign",
        Some("lin-outage-reassign"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    store.insert_ticket(tkt_reassign.clone());
    store.insert_execution(make_running_execution(
        &org,
        "exec_outage_reassign",
        "tkt_outage_reassign",
    ));
    let t1 = cancel_ts + ChronoDuration::seconds(2);
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-outage-reassign".into(),
        team_id: Some("lin-team-sub".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: Some("actor-dispatch-bot".into()),
        title: Some("Outage Reassign".into()),
        description: None,
        updated_at: t1,
    });

    engine.mark_degraded("outage for reassignment");
    engine
        .push_stage_transition(&org, &team, &tkt_reassign.id, TicketStage::InReview)
        .await
        .expect("buffer optimistic InReview");

    // Human reassigns delegate in Linear while keeping Linear state InProgress.
    let t2 = t1 + ChronoDuration::seconds(5);
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-outage-reassign".into(),
        team_id: Some("lin-team-sub".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: Some("human-delegate-99".into()),
        title: Some("Outage Reassign".into()),
        description: None,
        updated_at: t2,
    });

    let rec = engine
        .reconcile_after_reconnect(None)
        .await
        .expect("reconcile reassignment conflict");
    assert_eq!(rec.conflicts.len(), 1);
    assert!(matches!(
        rec.conflicts[0].reason,
        OutageConflictReason::AssignmentReassigned { .. }
    ));
    assert_eq!(rec.external_stops.len(), 1);
    assert_eq!(
        store
            .get_ticket_sync(&org, &tkt_reassign.id)
            .unwrap()
            .workflow
            .stage(),
        TicketStage::InProgress
    );

    // Subsequent inbound event with the same new delegate while run is still Cancelling must NOT
    // re-trigger `DelegateReassigned`!
    let t3 = t2 + ChronoDuration::seconds(2);
    let followup_event = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-outage-reassign",
            t3,
        ),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-outage-reassign".into(),
        created_at: None,
        updated_at: t3,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: t3,
        source: EventSource::Subscription,
        field_shape: vec![
            "id".into(),
            "state".into(),
            "team".into(),
            "delegate".into(),
        ],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-sub".into()),
            state_id: Some("st-in-progress".into()),
            delegate_id: Some("human-delegate-99".into()),
            has_delegate_field: true,
            title: Some("Outage Reassign Updated".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    let followup_out = engine
        .handle_inbound_event(&followup_event)
        .await
        .expect("follow-up event");
    assert!(matches!(
        followup_out,
        InboundSyncOutcome::Applied {
            external_stop: None,
            metadata_updated: true,
            ..
        }
    ));
}

#[tokio::test]
async fn pending_local_repair_heals_after_echo_ttl_expiry_and_before_catchup_without_false_stop_or_done_rejection()
 {
    let graphql = Arc::new(InMemoryLinearGraphqlClient::new());
    let mem_store = Arc::new(InMemorySyncStore::new());
    let store = Arc::new(FaultySyncStore::new(Arc::clone(&mem_store)));
    graphql.set_team_states("lin-team-r3", standard_five_states());

    let engine = LinearSyncEngine::new(
        LinearSyncConfig {
            echo_marker_ttl: Duration::from_millis(15),
            ..LinearSyncConfig::default()
        },
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine");
    let org = OrgId::new("org_1").unwrap();
    let team = TeamId::new("team_r3").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-r3", None)
        .await
        .expect("enroll");

    let tkt_in_prog = make_ticket(
        &org,
        "tkt_r3_ttl",
        Some("lin-r3-ttl"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    let tkt_done = make_ticket(
        &org,
        "tkt_r3_done",
        Some("lin-r3-done"),
        TicketStage::InReview,
        TicketKind::Code,
    );
    mem_store.insert_ticket(tkt_in_prog.clone());
    mem_store.insert_ticket(tkt_done.clone());
    mem_store.insert_execution(make_running_execution(&org, "exec_r3_ttl", "tkt_r3_ttl"));

    let t0 = Utc::now() - ChronoDuration::seconds(10);
    for (id, st) in [
        ("lin-r3-ttl", "st-in-progress"),
        ("lin-r3-done", "st-in-review"),
    ] {
        graphql.upsert_issue(LinearIssueSnapshot {
            id: id.into(),
            team_id: Some("lin-team-r3".into()),
            project_id: None,
            state_id: Some(st.into()),
            state_name: None,
            state_type: None,
            assignee_id: None,
            delegate_id: None,
            title: Some(id.into()),
            description: None,
            updated_at: t0,
        });
    }

    // 1. Push `InProgress -> InReview`, fail all local retries so PendingLocalRepair is recorded,
    //    let the echo TTL expire, and deliver a metadata-bumped inbound event with 1 retryable DB
    //    error on the repair path -> must retry, heal to InReview, and NOT trigger Stop Ticket!
    *store.fail_apply_steps_retryable_remaining.lock().unwrap() = 5;
    assert!(
        engine
            .push_stage_transition(&org, &team, &tkt_in_prog.id, TicketStage::InReview)
            .await
            .is_err()
    );
    tokio::time::sleep(Duration::from_millis(30)).await;
    *store.fail_apply_steps_retryable_remaining.lock().unwrap() = 1;

    let bumped_ts = Utc::now() + ChronoDuration::seconds(5);
    let expired_echo_event = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-r3-ttl",
            bumped_ts,
        ),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-r3-ttl".into(),
        created_at: None,
        updated_at: bumped_ts,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into(), "title".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-r3".into()),
            state_id: Some("st-in-review".into()),
            title: Some("Bumped Title".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    let healed_out = engine
        .handle_inbound_event(&expired_echo_event)
        .await
        .expect("expired echo repair retries and heals");
    assert!(matches!(
        healed_out,
        InboundSyncOutcome::SuppressedEcho {
            stage: TicketStage::InReview,
            ..
        }
    ));
    assert_eq!(
        mem_store
            .get_ticket_sync(&org, &tkt_in_prog.id)
            .unwrap()
            .workflow
            .stage(),
        TicketStage::InReview
    );
    assert!(
        mem_store.get_ticket_stop(&org, &tkt_in_prog.id).is_none(),
        "expired echo repair must NOT trigger a false Stop Ticket"
    );

    // 2. Push validated Code `Done` completion, fail local retries, let echo TTL expire, then run
    //    `reconcile_after_reconnect` (whose catch-up includes the `Done` issue): repair must run
    //    BEFORE catch-up so local ticket completes cleanly without `UseCompleteForDone`!
    let sha = GitCommitSha::parse("b".repeat(40)).unwrap();
    let pr = PullRequestRef::new(RepoIdentifier::parse("acme/dispatch").unwrap(), 99).unwrap();
    let policy = ReviewPolicy::default();
    let mut gate = ReviewGate::new(pr.clone(), "author", sha.clone(), policy).unwrap();
    gate.record_review_for_current_generation(
        ReviewRecord::new(
            ReviewId::new("rev_r3").unwrap(),
            pr.clone(),
            "reviewer",
            sha.clone(),
            ReviewVerdict::Approve,
            1,
            "approved",
        )
        .unwrap(),
    )
    .unwrap();

    *store.fail_apply_steps_retryable_remaining.lock().unwrap() = 5;
    assert!(
        engine
            .push_complete_code_ticket(
                &org,
                &team,
                &tkt_done.id,
                &pr,
                &sha,
                policy,
                &gate,
                true,
                true,
            )
            .await
            .is_err()
    );
    tokio::time::sleep(Duration::from_millis(30)).await;
    *store.fail_apply_steps_retryable_remaining.lock().unwrap() = 0;

    engine.mark_degraded("reconnect for done repair");
    engine
        .reconcile_after_reconnect(Some(t0))
        .await
        .expect("reconcile repairs Done before catch-up");
    assert_eq!(engine.health(), SyncHealth::Healthy);
    assert_eq!(
        mem_store
            .get_ticket_sync(&org, &tkt_done.id)
            .unwrap()
            .workflow
            .stage(),
        TicketStage::Done
    );

    // 3. Unrecoverable non-retryable DB error (`DbError::Workflow`) in
    //    `reconcile_pending_local_repairs` drops the repair cleanly without wedging
    //    reconciliation in `Degraded`.
    let tkt_non_code = make_ticket(
        &org,
        "tkt_r3_unrec_nc",
        Some("lin-r3-unrec-nc"),
        TicketStage::Backlog,
        TicketKind::NonCode,
    );
    mem_store.insert_ticket(tkt_non_code.clone());
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-r3-unrec-nc".into(),
        team_id: Some("lin-team-r3".into()),
        project_id: None,
        state_id: Some("st-backlog".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: None,
        title: Some("Unrec NonCode".into()),
        description: None,
        updated_at: t0,
    });
    *store.fail_apply_steps_retryable_remaining.lock().unwrap() = 5;
    assert!(
        engine
            .push_stage_transition(&org, &team, &tkt_non_code.id, TicketStage::Ready)
            .await
            .is_err()
    );
    *store.fail_apply_steps_retryable_remaining.lock().unwrap() = 0;

    // Move local ticket independently to `Done` so applying the pending `[Ready]` repair fails
    // with a real non-retryable `DbError::Workflow(CannotLeaveDone)`.
    let mut w1 = TicketWorkflow::new_with_kind(TicketStage::Backlog, TicketKind::NonCode).unwrap();
    w1.transition_to(TicketStage::Ready).unwrap();
    let mut w2 = w1.clone();
    w2.transition_to(TicketStage::InProgress).unwrap();
    let mut w3 = w2.clone();
    w3.complete_non_code(true).unwrap();
    mem_store
        .apply_ticket_workflow_steps(&org, &tkt_non_code.id, &[w1, w2, w3])
        .await
        .unwrap();

    engine.mark_degraded("reconcile with unrecoverable repair");
    engine
        .reconcile_after_reconnect(None)
        .await
        .expect("unrecoverable repair must not wedge reconciliation");
    assert_eq!(engine.health(), SyncHealth::Healthy);
    assert_eq!(
        mem_store
            .get_ticket_sync(&org, &tkt_non_code.id)
            .unwrap()
            .workflow
            .stage(),
        TicketStage::Done
    );
}

#[tokio::test]
async fn reconcile_reassignment_delete_failure_retry_never_pushes_reverted_outage_mutation() {
    let graphql = Arc::new(InMemoryLinearGraphqlClient::new());
    let mem_store = Arc::new(InMemorySyncStore::new());
    let store = Arc::new(FaultySyncStore::new(Arc::clone(&mem_store)));
    graphql.set_team_states("lin-team-r3b", standard_five_states());

    let engine = LinearSyncEngine::new(
        LinearSyncConfig {
            dispatch_actor_id: Some("actor-dispatch-bot".into()),
            ..LinearSyncConfig::default()
        },
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine");
    let org = OrgId::new("org_1").unwrap();
    let team = TeamId::new("team_r3b").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-r3b", None)
        .await
        .expect("enroll");

    let tkt = make_ticket(
        &org,
        "tkt_r3_del_retry",
        Some("lin-r3-del-retry"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    mem_store.insert_ticket(tkt.clone());
    mem_store.insert_execution(make_running_execution(
        &org,
        "exec_r3_del_retry",
        "tkt_r3_del_retry",
    ));
    engine.register_ticket_assignment(
        "lin-r3-del-retry",
        TicketAssignmentExpectation {
            expected_delegate_id: Some("actor-dispatch-bot".into()),
            expected_assignee_id: None,
        },
    );

    let t0 = Utc::now() - ChronoDuration::seconds(10);
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-r3-del-retry".into(),
        team_id: Some("lin-team-r3b".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: Some("actor-dispatch-bot".into()),
        title: Some("Del Retry".into()),
        description: None,
        updated_at: t0,
    });

    // Buffer optimistic InProgress -> InReview during outage.
    engine.mark_degraded("outage for delete-failure retry");
    engine
        .push_stage_transition(&org, &team, &tkt.id, TicketStage::InReview)
        .await
        .expect("buffer InReview");

    // Human reassigns delegate in Linear without changing Linear's InProgress state.
    let t1 = t0 + ChronoDuration::seconds(5);
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-r3-del-retry".into(),
        team_id: Some("lin-team-r3b".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: Some("human-delegate-42".into()),
        title: Some("Del Retry".into()),
        description: None,
        updated_at: t1,
    });

    // Fail `delete_outage_mutation` once AFTER local revert + stop succeed.
    *store.fail_delete_outbox_remaining.lock().unwrap() = 1;
    assert!(engine.reconcile_after_reconnect(None).await.is_err());
    assert_eq!(engine.health(), SyncHealth::Degraded);
    assert_eq!(engine.buffered_outbound_count(), 1);
    assert_eq!(
        mem_store
            .get_ticket_sync(&org, &tkt.id)
            .unwrap()
            .workflow
            .stage(),
        TicketStage::InProgress
    );
    assert!(mem_store.get_ticket_stop(&org, &tkt.id).is_some());

    // Retry reconcile: MUST still report the `AssignmentReassigned` conflict (no silent conflict
    // loss!) and MUST NOT push the reverted `InReview` mutation to Linear!
    let retry = engine
        .reconcile_after_reconnect(None)
        .await
        .expect("retry reconcile succeeds");
    assert_eq!(retry.outbound_flushed, 0);
    assert_eq!(retry.conflicts.len(), 1);
    assert!(matches!(
        retry.conflicts[0].reason,
        OutageConflictReason::AssignmentReassigned { .. }
    ));
    assert_eq!(engine.health(), SyncHealth::Healthy);
    assert_eq!(engine.buffered_outbound_count(), 0);
    assert!(mem_store.list_outage_mutations().await.unwrap().is_empty());
    assert_eq!(
        graphql
            .get_issue_sync("lin-r3-del-retry")
            .unwrap()
            .state_id
            .as_deref(),
        Some("st-in-progress"),
        "retry after outbox-delete failure must NEVER push the reverted InReview mutation"
    );
    assert_eq!(
        mem_store
            .get_ticket_sync(&org, &tkt.id)
            .unwrap()
            .workflow
            .stage(),
        TicketStage::InProgress
    );

    // 2. Non-revertable `Done` completion buffered during outage with delegate reassignment +
    //    `delete_outage_mutation` failure: retry MUST still detect reassignment (because
    //    `expected_assignments` update was deferred) and MUST NOT push `Done` onto the reassigned
    //    Linear issue!
    let tkt_done = make_ticket(
        &org,
        "tkt_r4_done_del",
        Some("lin-r4-done-del"),
        TicketStage::InProgress,
        TicketKind::NonCode,
    );
    mem_store.insert_ticket(tkt_done.clone());
    mem_store.insert_execution(make_running_execution(
        &org,
        "exec_r4_done_del",
        "tkt_r4_done_del",
    ));
    engine.register_ticket_assignment(
        "lin-r4-done-del",
        TicketAssignmentExpectation {
            expected_delegate_id: Some("actor-dispatch-bot".into()),
            expected_assignee_id: None,
        },
    );
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-r4-done-del".into(),
        team_id: Some("lin-team-r3b".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: Some("actor-dispatch-bot".into()),
        title: Some("Done Del Retry".into()),
        description: None,
        updated_at: t1,
    });

    engine.mark_degraded("outage for done reassignment retry");
    engine
        .push_complete_non_code_ticket(&org, &team, &tkt_done.id, true)
        .await
        .expect("buffer Done during outage");

    // Human reassigns delegate in Linear while keeping Linear state InProgress.
    let t2 = t1 + ChronoDuration::seconds(5);
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-r4-done-del".into(),
        team_id: Some("lin-team-r3b".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: Some("human-delegate-77".into()),
        title: Some("Done Del Retry".into()),
        description: None,
        updated_at: t2,
    });

    *store.fail_delete_outbox_remaining.lock().unwrap() = 1;
    assert!(engine.reconcile_after_reconnect(None).await.is_err());
    assert_eq!(engine.health(), SyncHealth::Degraded);
    assert_eq!(engine.buffered_outbound_count(), 1);
    // Local stage remains Done because `Done -> InProgress` cannot revert.
    assert_eq!(
        mem_store
            .get_ticket_sync(&org, &tkt_done.id)
            .unwrap()
            .workflow
            .stage(),
        TicketStage::Done
    );

    // Intervening live inbound event arriving while the outage mutation is still buffered MUST
    // NOT overwrite `expected_assignments` with the human delegate!
    let intervening_live = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-r4-done-del",
            t2,
        ),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-r4-done-del".into(),
        created_at: None,
        updated_at: t2,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec![
            "id".into(),
            "state".into(),
            "team".into(),
            "delegate".into(),
        ],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-r3b".into()),
            state_id: Some("st-in-progress".into()),
            delegate_id: Some("human-delegate-77".into()),
            has_delegate_field: true,
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    engine
        .handle_inbound_event(&intervening_live)
        .await
        .expect("intervening live event");

    let done_retry = engine
        .reconcile_after_reconnect(None)
        .await
        .expect("retry succeeds without pushing Done");
    assert_eq!(done_retry.outbound_flushed, 0);
    assert_eq!(done_retry.conflicts.len(), 1);
    assert!(matches!(
        done_retry.conflicts[0].reason,
        OutageConflictReason::AssignmentReassigned { .. }
    ));
    assert_eq!(
        graphql
            .get_issue_sync("lin-r4-done-del")
            .unwrap()
            .state_id
            .as_deref(),
        Some("st-in-progress"),
        "retry must NEVER push Done onto a human-reassigned Linear issue"
    );

    // 3. Untracked NON-EXECUTING ticket (`has_active_execution == false`) moved out of InProgress
    //    during an outage while `config.dispatch_actor_id` is configured and Linear has
    //    `delegate_id: None` MUST flush cleanly without a false `AssignmentReassigned` conflict!
    let tkt_idle = make_ticket(
        &org,
        "tkt_r5_idle_inprog",
        Some("lin-r5-idle-inprog"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    mem_store.insert_ticket(tkt_idle.clone());
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-r5-idle-inprog".into(),
        team_id: Some("lin-team-r3b".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: None,
        title: Some("Idle InProgress".into()),
        description: None,
        updated_at: t2,
    });
    engine.mark_degraded("outage for idle non-executing ticket");
    engine
        .push_stage_transition(&org, &team, &tkt_idle.id, TicketStage::InReview)
        .await
        .expect("buffer idle transition");
    let idle_rec = engine
        .reconcile_after_reconnect(None)
        .await
        .expect("reconcile idle ticket");
    assert_eq!(idle_rec.conflicts.len(), 0);
    assert_eq!(idle_rec.outbound_flushed, 1);
    assert_eq!(
        graphql
            .get_issue_sync("lin-r5-idle-inprog")
            .unwrap()
            .state_id
            .as_deref(),
        Some("st-in-review")
    );

    // 4. Untracked executing InProgress ticket (NO `register_ticket_assignment`, relying solely
    //    on `config.dispatch_actor_id`) buffers `InProgress -> Done`, then its execution finishes
    //    (becomes terminal `Succeeded` -> `has_active_execution == false`) BEFORE reconnect while
    //    a human reassigns Linear: `had_active_execution` persisted on the outage mutation MUST
    //    still detect `AssignmentReassigned` and NEVER push `Done`!
    let tkt_untracked_term = make_ticket(
        &org,
        "tkt_r6_untracked_term",
        Some("lin-r6-untracked-term"),
        TicketStage::InProgress,
        TicketKind::NonCode,
    );
    mem_store.insert_ticket(tkt_untracked_term.clone());
    mem_store.insert_execution(make_running_execution(
        &org,
        "exec_r6_untracked_term",
        "tkt_r6_untracked_term",
    ));
    let t3 = t2 + ChronoDuration::seconds(5);
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-r6-untracked-term".into(),
        team_id: Some("lin-team-r3b".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: Some("actor-dispatch-bot".into()),
        title: Some("Untracked Terminal".into()),
        description: None,
        updated_at: t3,
    });
    engine.mark_degraded("outage for untracked terminal run");
    engine
        .push_complete_non_code_ticket(&org, &team, &tkt_untracked_term.id, true)
        .await
        .expect("buffer untracked Done");

    // Execution finishes (`Completed` -> `has_active_execution == false`) before reconcile runs.
    let terminal_exec = ExecutionRecord::from_persisted(
        ExecutionId::new("exec_r6_untracked_term").unwrap(),
        org.clone(),
        ProjectId::new("proj_1").unwrap(),
        tkt_untracked_term.id.clone(),
        vec![],
        AgentId::new("agent_1").unwrap(),
        None,
        ExecutionOutcome::Completed,
        None,
        None,
        None,
    )
    .unwrap();
    mem_store.replace_execution(terminal_exec);

    // Human reassigns delegate in Linear while keeping Linear state InProgress.
    let t4 = t3 + ChronoDuration::seconds(5);
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-r6-untracked-term".into(),
        team_id: Some("lin-team-r3b".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: Some("human-delegate-88".into()),
        title: Some("Untracked Terminal".into()),
        description: None,
        updated_at: t4,
    });

    // Fail `delete_outage_mutation` once to exercise the full retry path for untracked tickets too!
    *store.fail_delete_outbox_remaining.lock().unwrap() = 1;
    assert!(engine.reconcile_after_reconnect(None).await.is_err());
    let term_retry = engine
        .reconcile_after_reconnect(None)
        .await
        .expect("untracked terminal retry detects reassignment");
    assert_eq!(term_retry.outbound_flushed, 0);
    assert_eq!(term_retry.conflicts.len(), 1);
    assert!(matches!(
        term_retry.conflicts[0].reason,
        OutageConflictReason::AssignmentReassigned { .. }
    ));
    assert_eq!(
        graphql
            .get_issue_sync("lin-r6-untracked-term")
            .unwrap()
            .state_id
            .as_deref(),
        Some("st-in-progress")
    );

    // 5. Untracked executing ticket buffered `InProgress -> InReview` during outage receives an
    //    intervening live inbound reassignment event BEFORE reconcile: MUST trigger Stop Ticket
    //    immediately even though local stage is already `InReview`!
    let tkt_live_untracked = make_ticket(
        &org,
        "tkt_r6_live_untracked",
        Some("lin-r6-live-untracked"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    mem_store.insert_ticket(tkt_live_untracked.clone());
    mem_store.insert_execution(make_running_execution(
        &org,
        "exec_r6_live_untracked",
        "tkt_r6_live_untracked",
    ));
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-r6-live-untracked".into(),
        team_id: Some("lin-team-r3b".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: Some("actor-dispatch-bot".into()),
        title: Some("Live Untracked".into()),
        description: None,
        updated_at: t4,
    });
    engine.mark_degraded("outage for live untracked reassignment");
    engine
        .push_stage_transition(&org, &team, &tkt_live_untracked.id, TicketStage::InReview)
        .await
        .expect("buffer live untracked InReview");

    let t5 = t4 + ChronoDuration::seconds(2);
    let live_reassign = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-r6-live-untracked",
            t5,
        ),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-r6-live-untracked".into(),
        created_at: None,
        updated_at: t5,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec![
            "id".into(),
            "state".into(),
            "team".into(),
            "delegate".into(),
        ],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-r3b".into()),
            state_id: Some("st-in-progress".into()),
            delegate_id: Some("human-delegate-91".into()),
            has_delegate_field: true,
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    let live_out = engine
        .handle_inbound_event(&live_reassign)
        .await
        .expect("live untracked reassignment");
    assert!(matches!(
        live_out,
        InboundSyncOutcome::Applied {
            external_stop: Some(_),
            ..
        }
    ));
    assert!(
        mem_store
            .get_ticket_stop(&org, &tkt_live_untracked.id)
            .is_some()
    );
    // Keep mock Linear remote in sync with the live reassignment and drain scenario 5 before scenario 6.
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-r6-live-untracked".into(),
        team_id: Some("lin-team-r3b".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: Some("human-delegate-91".into()),
        title: Some("Live Untracked".into()),
        description: None,
        updated_at: t5,
    });
    let rec5 = engine
        .reconcile_after_reconnect(None)
        .await
        .expect("reconcile scenario 5");
    assert_eq!(rec5.conflicts.len(), 1);
    assert!(matches!(
        rec5.conflicts[0].reason,
        OutageConflictReason::AssignmentReassigned { .. }
    ));
    assert_eq!(engine.buffered_outbound_count(), 0);

    // 6. Buffered `Ready -> InProgress` outage transition (with active execution, `delegate_id:
    //    None`, and `config.dispatch_actor_id` set) MUST NOT anchor `expected_assignments` or
    //    falsely trigger `DelegateReassigned` on a live inbound event or reconnect!
    let tkt_ready_inprog = make_ticket(
        &org,
        "tkt_r8_ready_ip",
        Some("lin-r8-ready-ip"),
        TicketStage::Ready,
        TicketKind::Code,
    );
    mem_store.insert_ticket(tkt_ready_inprog.clone());
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-r8-ready-ip".into(),
        team_id: Some("lin-team-r3b".into()),
        project_id: None,
        state_id: Some("st-ready".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: None,
        title: Some("Ready to IP".into()),
        description: None,
        updated_at: t5,
    });
    engine.mark_degraded("outage for ready->inprogress");
    engine
        .push_stage_transition(&org, &team, &tkt_ready_inprog.id, TicketStage::InProgress)
        .await
        .expect("buffer Ready -> InProgress");
    mem_store.insert_execution(make_running_execution(
        &org,
        "exec_r8_ready_ip",
        "tkt_r8_ready_ip",
    ));

    // Live inbound event with `state = InProgress` and `delegate_id: None` while buffered MUST NOT
    // trigger a false `DelegateReassigned` Stop Ticket or poison `expected_assignments`!
    let t6 = t5 + ChronoDuration::seconds(2);
    let live_ip_no_delegate = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-r8-ready-ip",
            t6,
        ),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-r8-ready-ip".into(),
        created_at: None,
        updated_at: t6,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec![
            "id".into(),
            "state".into(),
            "team".into(),
            "delegate".into(),
        ],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-r3b".into()),
            state_id: Some("st-in-progress".into()),
            delegate_id: None,
            has_delegate_field: true,
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    let live_ip_out = engine
        .handle_inbound_event(&live_ip_no_delegate)
        .await
        .expect("live inbound on buffered Ready->InProgress");
    assert!(matches!(
        live_ip_out,
        InboundSyncOutcome::Applied {
            external_stop: None,
            ..
        }
    ));
    assert!(
        mem_store
            .get_ticket_stop(&org, &tkt_ready_inprog.id)
            .is_none(),
        "buffered Ready -> InProgress with delegate: None must NOT falsely stop"
    );

    // Reconnect MUST flush `lin-r8-ready-ip` to `st-in-progress` with zero `AssignmentReassigned`
    // conflicts, proving `expected_assignments` was never anchored.
    let rec6 = engine
        .reconcile_after_reconnect(None)
        .await
        .expect("reconcile scenario 6");
    assert_eq!(rec6.conflicts.len(), 0);
    assert_eq!(rec6.outbound_flushed, 1);
    assert_eq!(engine.health(), SyncHealth::Healthy);
    assert_eq!(engine.buffered_outbound_count(), 0);
    assert_eq!(
        graphql
            .get_issue_sync("lin-r8-ready-ip")
            .unwrap()
            .state_id
            .as_deref(),
        Some("st-in-progress")
    );
    assert!(
        mem_store
            .get_ticket_stop(&org, &tkt_ready_inprog.id)
            .is_none()
    );
}

#[tokio::test]
async fn external_move_back_to_unhealed_stage_disarms_pending_repair_while_stale_frame_keeps_it() {
    let graphql = Arc::new(InMemoryLinearGraphqlClient::new());
    let mem_store = Arc::new(InMemorySyncStore::new());
    let store = Arc::new(FaultySyncStore::new(Arc::clone(&mem_store)));
    graphql.set_team_states("lin-team-r4", standard_five_states());

    let engine = LinearSyncEngine::new(
        LinearSyncConfig {
            // Keep default 60s echo TTL so we also verify that disarming the repair invalidates
            // live echo markers (preventing a subsequent untimestamped external move within TTL
            // from being falsely suppressed as `Echo`).
            echo_marker_ttl: Duration::from_secs(60),
            ..LinearSyncConfig::default()
        },
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine");
    let org = OrgId::new("org_1").unwrap();
    let team = TeamId::new("team_r4").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-r4", None)
        .await
        .expect("enroll");

    let tkt = make_ticket(
        &org,
        "tkt_r4_disarm",
        Some("lin-r4-disarm"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    mem_store.insert_ticket(tkt.clone());
    mem_store.insert_execution(make_running_execution(
        &org,
        "exec_r4_disarm",
        "tkt_r4_disarm",
    ));

    let t0 = Utc::now() - ChronoDuration::seconds(20);
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-r4-disarm".into(),
        team_id: Some("lin-team-r4".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: None,
        title: Some("Disarm".into()),
        description: None,
        updated_at: t0,
    });

    // Push InProgress -> InReview, fail all local retries so PendingLocalRepair is armed while
    // local DB stays InProgress.
    *store.fail_apply_steps_retryable_remaining.lock().unwrap() = 5;
    assert!(
        engine
            .push_stage_transition(&org, &team, &tkt.id, TicketStage::InReview)
            .await
            .is_err()
    );
    *store.fail_apply_steps_retryable_remaining.lock().unwrap() = 0;
    let pushed_ts = graphql.get_issue_sync("lin-r4-disarm").unwrap().updated_at;

    // 1. Delayed pre-push frame (`pushed_ts - 5s`, `st-in-progress`) MUST be ignored as stale
    //    without disarming the live repair.
    let stale_ts = pushed_ts - ChronoDuration::seconds(5);
    let stale_event = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-r4-disarm",
            stale_ts,
        ),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-r4-disarm".into(),
        created_at: None,
        updated_at: stale_ts,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-r4".into()),
            state_id: Some("st-in-progress".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    assert!(matches!(
        engine.handle_inbound_event(&stale_event).await.unwrap(),
        InboundSyncOutcome::IgnoredStaleEvent { .. }
    ));

    // 2. Non-stale external move back to `st-in-progress` (`observed_stage == current_stage`)
    //    MUST disarm the stale `PendingLocalRepair`.
    let back_ts = pushed_ts + ChronoDuration::seconds(5);
    let back_event = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-r4-disarm",
            back_ts,
        ),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-r4-disarm".into(),
        created_at: None,
        updated_at: back_ts,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-r4".into()),
            state_id: Some("st-in-progress".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    assert!(matches!(
        engine.handle_inbound_event(&back_event).await.unwrap(),
        InboundSyncOutcome::Applied {
            current_stage: TicketStage::InProgress,
            external_stop: None,
            ..
        }
    ));

    // 3. Later genuine external move to `st-in-review` (even without a server timestamp and well
    //    within the 60s echo TTL!) MUST NOT match the disarmed repair or a stale echo marker: it
    //    MUST apply as an external edit and trigger `Stop Ticket`!
    let ext_ts = pushed_ts + ChronoDuration::seconds(10);
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-r4-disarm".into(),
        team_id: Some("lin-team-r4".into()),
        project_id: None,
        state_id: Some("st-in-review".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: None,
        title: Some("Disarm".into()),
        description: None,
        updated_at: ext_ts,
    });
    let ext_review_event = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-r4-disarm",
            ext_ts,
        ),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-r4-disarm".into(),
        created_at: None,
        updated_at: ext_ts,
        has_server_timestamp: false,
        has_updated_at: false,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-r4".into()),
            state_id: Some("st-in-review".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    let ext_out = engine
        .handle_inbound_event(&ext_review_event)
        .await
        .expect("genuine external move applies and stops");
    assert!(matches!(
        ext_out,
        InboundSyncOutcome::Applied {
            current_stage: TicketStage::InReview,
            external_stop: Some(ref stop),
            ..
        } if matches!(stop.reason, ExternalStopReason::StageMovedOutOfInProgress { .. })
    ));
    assert!(mem_store.get_ticket_stop(&org, &tkt.id).is_some());

    // 4. Rapid `Ready -> InProgress` then `InProgress -> InReview` (arming PendingLocalRepair):
    //    older in-TTL `InProgress` echo marker MUST NOT suppress an untimestamped external revert
    //    back to `InProgress`, and a subsequent external move to `InReview` MUST trigger Stop!
    let tkt_rapid = make_ticket(
        &org,
        "tkt_r6_rapid",
        Some("lin-r6-rapid"),
        TicketStage::Ready,
        TicketKind::Code,
    );
    mem_store.insert_ticket(tkt_rapid.clone());
    mem_store.insert_execution(make_running_execution(
        &org,
        "exec_r6_rapid",
        "tkt_r6_rapid",
    ));
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-r6-rapid".into(),
        team_id: Some("lin-team-r4".into()),
        project_id: None,
        state_id: Some("st-ready".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: None,
        title: Some("Rapid".into()),
        description: None,
        updated_at: ext_ts,
    });
    engine
        .push_stage_transition(&org, &team, &tkt_rapid.id, TicketStage::InProgress)
        .await
        .expect("push Ready -> InProgress");
    *store.fail_apply_steps_retryable_remaining.lock().unwrap() = 5;
    assert!(
        engine
            .push_stage_transition(&org, &team, &tkt_rapid.id, TicketStage::InReview)
            .await
            .is_err()
    );
    *store.fail_apply_steps_retryable_remaining.lock().unwrap() = 0;

    // Untimestamped external revert back to `st-in-progress` within 60s TTL MUST NOT return
    // `SuppressedEcho` and MUST disarm the `st-in-review` repair + invalidate echo cache.
    let rapid_revert_ts =
        graphql.get_issue_sync("lin-r6-rapid").unwrap().updated_at + ChronoDuration::seconds(2);
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-r6-rapid".into(),
        team_id: Some("lin-team-r4".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: None,
        title: Some("Rapid".into()),
        description: None,
        updated_at: rapid_revert_ts,
    });
    let untimestamped_revert = NormalizedLinearEvent {
        dedupe_key: "untimestamped-revert-r6".into(),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-r6-rapid".into(),
        created_at: None,
        updated_at: Utc::now(),
        has_server_timestamp: false,
        has_updated_at: false,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-r4".into()),
            state_id: Some("st-in-progress".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    assert!(matches!(
        engine
            .handle_inbound_event(&untimestamped_revert)
            .await
            .unwrap(),
        InboundSyncOutcome::Applied {
            current_stage: TicketStage::InProgress,
            external_stop: None,
            ..
        }
    ));

    // Subsequent external move to `st-in-review` MUST apply and trigger `Stop Ticket`!
    let later_review = NormalizedLinearEvent {
        dedupe_key: "later-review-r6".into(),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-r6-rapid".into(),
        created_at: None,
        updated_at: Utc::now() + ChronoDuration::seconds(5),
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-r4".into()),
            state_id: Some("st-in-review".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    assert!(matches!(
        engine.handle_inbound_event(&later_review).await.unwrap(),
        InboundSyncOutcome::Applied {
            current_stage: TicketStage::InReview,
            external_stop: Some(_),
            ..
        }
    ));

    // 5. Reconnect `reconcile_pending_local_repairs` dropping a superseded repair (remote moved
    //    back to `st-in-progress` during disconnect) MUST ALSO invalidate `echo_cache` so a later
    //    untimestamped external move to `st-in-review` within 60s TTL triggers `Stop Ticket`!
    let tkt_rec_inv = make_ticket(
        &org,
        "tkt_r6_rec_inv",
        Some("lin-r6-rec-inv"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    mem_store.insert_ticket(tkt_rec_inv.clone());
    mem_store.insert_execution(make_running_execution(
        &org,
        "exec_r6_rec_inv",
        "tkt_r6_rec_inv",
    ));
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-r6-rec-inv".into(),
        team_id: Some("lin-team-r4".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: None,
        title: Some("Rec Inv".into()),
        description: None,
        updated_at: ext_ts,
    });
    *store.fail_apply_steps_retryable_remaining.lock().unwrap() = 5;
    assert!(
        engine
            .push_stage_transition(&org, &team, &tkt_rec_inv.id, TicketStage::InReview)
            .await
            .is_err()
    );
    *store.fail_apply_steps_retryable_remaining.lock().unwrap() = 0;
    let rec_inv_t1 = graphql.get_issue_sync("lin-r6-rec-inv").unwrap().updated_at;

    // Human moves remote back to `st-in-progress` at T2 > T1 during disconnect before reconcile runs.
    let rec_inv_t2 = rec_inv_t1 + ChronoDuration::seconds(10);
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-r6-rec-inv".into(),
        team_id: Some("lin-team-r4".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: None,
        title: Some("Rec Inv".into()),
        description: None,
        updated_at: rec_inv_t2,
    });
    engine.mark_degraded("disconnect before repair drop");
    engine
        .reconcile_after_reconnect(None)
        .await
        .expect("reconcile drops superseded repair and invalidates echo");

    // Delayed pre-divergence T1 echo (`st-in-review` at T1 < T2) MUST be ignored as stale without
    // triggering a false `Stop Ticket`!
    let delayed_t1_echo = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-r6-rec-inv",
            rec_inv_t1,
        ),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-r6-rec-inv".into(),
        created_at: None,
        updated_at: rec_inv_t1,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-r4".into()),
            state_id: Some("st-in-review".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    assert!(matches!(
        engine.handle_inbound_event(&delayed_t1_echo).await.unwrap(),
        InboundSyncOutcome::IgnoredStaleEvent { .. }
    ));
    assert!(mem_store.get_ticket_stop(&org, &tkt_rec_inv.id).is_none());

    let rec_inv_t3 = rec_inv_t2 + ChronoDuration::seconds(15);
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-r6-rec-inv".into(),
        team_id: Some("lin-team-r4".into()),
        project_id: None,
        state_id: Some("st-in-review".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: None,
        title: Some("Rec Inv".into()),
        description: None,
        updated_at: rec_inv_t3,
    });
    let untimestamped_ext = NormalizedLinearEvent {
        dedupe_key: "untimestamped-rec-inv-r6".into(),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-r6-rec-inv".into(),
        created_at: None,
        updated_at: Utc::now() + ChronoDuration::seconds(15),
        has_server_timestamp: false,
        has_updated_at: false,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-r4".into()),
            state_id: Some("st-in-review".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    assert!(matches!(
        engine
            .handle_inbound_event(&untimestamped_ext)
            .await
            .unwrap(),
        InboundSyncOutcome::Applied {
            current_stage: TicketStage::InReview,
            external_stop: Some(_),
            ..
        }
    ));
}

#[tokio::test]
async fn rapid_outbound_transitions_external_revert_without_or_with_timestamp_stops_ticket() {
    struct OptionalTimestampGraphql {
        inner: InMemoryLinearGraphqlClient,
        omit_updated_at_for_state: Mutex<Option<String>>,
    }

    #[async_trait::async_trait]
    impl LinearGraphqlClient for OptionalTimestampGraphql {
        async fn list_team_workflow_states(
            &self,
            linear_team_id: &str,
        ) -> Result<Vec<LinearWorkflowState>, LinearBidirectionalError> {
            self.inner.list_team_workflow_states(linear_team_id).await
        }

        async fn create_workflow_state(
            &self,
            input: CreateWorkflowStateInput,
        ) -> Result<LinearWorkflowState, LinearBidirectionalError> {
            self.inner.create_workflow_state(input).await
        }

        async fn update_issue(
            &self,
            input: UpdateLinearIssueInput,
        ) -> Result<LinearIssueUpdateResult, LinearBidirectionalError> {
            let omit = self
                .omit_updated_at_for_state
                .lock()
                .unwrap()
                .as_deref()
                .is_some_and(|st| input.state_id.as_deref() == Some(st));
            let mut result = self.inner.update_issue(input).await?;
            if omit {
                result.updated_at = None;
            }
            Ok(result)
        }

        async fn get_issue(
            &self,
            linear_issue_id: &str,
        ) -> Result<Option<LinearIssueSnapshot>, LinearBidirectionalError> {
            self.inner.get_issue(linear_issue_id).await
        }

        async fn fetch_catchup_issues(
            &self,
            since: chrono::DateTime<Utc>,
            limit: usize,
            max_pages: usize,
        ) -> Result<Vec<NormalizedLinearEvent>, LinearBidirectionalError> {
            self.inner
                .fetch_catchup_issues(since, limit, max_pages)
                .await
        }
    }

    let graphql = Arc::new(OptionalTimestampGraphql {
        inner: InMemoryLinearGraphqlClient::default(),
        omit_updated_at_for_state: Mutex::new(None),
    });
    graphql
        .inner
        .set_team_states("lin-team-echo", standard_five_states());
    let store = Arc::new(InMemorySyncStore::default());
    // Disable inbound hydration here so Case A directly exercises untimestamped echo-cache matching
    // on rapid transitions even when `fetch_missing_inbound_fields` is turned off.
    let engine = LinearSyncEngine::new(
        LinearSyncConfig {
            fetch_missing_inbound_fields: false,
            ..LinearSyncConfig::default()
        },
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine");

    let org = OrgId::new("org_echo_rev").unwrap();
    let team = TeamId::new("team_echo_rev").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-echo", None)
        .await
        .expect("enroll");

    // Case A: Backlog -> Ready -> InProgress, followed by untimestamped external revert to Ready.
    let tkt_a = make_ticket(
        &org,
        "tkt_echo_untimestamped",
        Some("lin-echo-a"),
        TicketStage::Backlog,
        TicketKind::Code,
    );
    store.insert_ticket(tkt_a.clone());
    graphql.inner.upsert_issue(LinearIssueSnapshot {
        id: "lin-echo-a".into(),
        team_id: Some("lin-team-echo".into()),
        project_id: None,
        state_id: Some("st-backlog".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: None,
        title: Some("Echo A".into()),
        description: None,
        updated_at: Utc::now() - ChronoDuration::seconds(30),
    });

    engine
        .push_stage_transition(&org, &team, &tkt_a.id, TicketStage::Ready)
        .await
        .expect("push Ready");
    engine
        .push_stage_transition(&org, &team, &tkt_a.id, TicketStage::InProgress)
        .await
        .expect("push InProgress");
    store.insert_execution(make_running_execution(
        &org,
        "exec_echo_a",
        "tkt_echo_untimestamped",
    ));

    let untimestamped_revert = NormalizedLinearEvent {
        dedupe_key: "echo-a-untimestamped-revert".into(),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-echo-a".into(),
        created_at: None,
        updated_at: Utc::now(),
        has_server_timestamp: false,
        has_updated_at: false,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-echo".into()),
            state_id: Some("st-ready".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    let out_a = engine
        .handle_inbound_event(&untimestamped_revert)
        .await
        .expect("untimestamped revert applies and stops");
    assert!(matches!(
        out_a,
        InboundSyncOutcome::Applied {
            current_stage: TicketStage::Ready,
            external_stop: Some(ref stop),
            ..
        } if matches!(stop.reason, ExternalStopReason::StageMovedOutOfInProgress { .. })
    ));
    assert!(store.get_ticket_stop(&org, &tkt_a.id).is_some());

    // Case B: Backlog -> Ready push returns `updated_at: None`, then Ready -> InProgress returns
    // `t2`, followed by timestamped external revert to Ready at `t3 > t2`.
    let tkt_b = make_ticket(
        &org,
        "tkt_echo_none_ts",
        Some("lin-echo-b"),
        TicketStage::Backlog,
        TicketKind::Code,
    );
    store.insert_ticket(tkt_b.clone());
    graphql.inner.upsert_issue(LinearIssueSnapshot {
        id: "lin-echo-b".into(),
        team_id: Some("lin-team-echo".into()),
        project_id: None,
        state_id: Some("st-backlog".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: None,
        title: Some("Echo B".into()),
        description: None,
        updated_at: Utc::now() - ChronoDuration::seconds(30),
    });

    *graphql.omit_updated_at_for_state.lock().unwrap() = Some("st-ready".into());
    engine
        .push_stage_transition(&org, &team, &tkt_b.id, TicketStage::Ready)
        .await
        .expect("push Ready with updated_at=None");
    *graphql.omit_updated_at_for_state.lock().unwrap() = None;
    let pushed_in_prog = engine
        .push_stage_transition(&org, &team, &tkt_b.id, TicketStage::InProgress)
        .await
        .expect("push InProgress");
    let t2 = match pushed_in_prog {
        OutboundSyncOutcome::Pushed { updated_at, .. } => updated_at.expect("t2 timestamp"),
        other => panic!("expected Pushed, got {other:?}"),
    };
    store.insert_execution(make_running_execution(
        &org,
        "exec_echo_b",
        "tkt_echo_none_ts",
    ));

    let t3 = t2 + ChronoDuration::seconds(5);
    let timestamped_revert = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(ResourceKind::Issue, "lin-echo-b", t3),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-echo-b".into(),
        created_at: None,
        updated_at: t3,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-echo".into()),
            state_id: Some("st-ready".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    let out_b = engine
        .handle_inbound_event(&timestamped_revert)
        .await
        .expect("timestamped revert applies and stops");
    assert!(matches!(
        out_b,
        InboundSyncOutcome::Applied {
            current_stage: TicketStage::Ready,
            external_stop: Some(ref stop),
            ..
        } if matches!(stop.reason, ExternalStopReason::StageMovedOutOfInProgress { .. })
    ));
    assert!(store.get_ticket_stop(&org, &tkt_b.id).is_some());
}

#[tokio::test]
async fn concurrent_mark_degraded_and_cancellation_during_reconcile_never_promote_healthy() {
    struct GatedCatchupGraphql {
        inner: InMemoryLinearGraphqlClient,
        entered: Arc<Notify>,
        release: Arc<Notify>,
    }

    #[async_trait::async_trait]
    impl LinearGraphqlClient for GatedCatchupGraphql {
        async fn list_team_workflow_states(
            &self,
            linear_team_id: &str,
        ) -> Result<Vec<LinearWorkflowState>, LinearBidirectionalError> {
            self.inner.list_team_workflow_states(linear_team_id).await
        }

        async fn create_workflow_state(
            &self,
            input: CreateWorkflowStateInput,
        ) -> Result<LinearWorkflowState, LinearBidirectionalError> {
            self.inner.create_workflow_state(input).await
        }

        async fn update_issue(
            &self,
            input: UpdateLinearIssueInput,
        ) -> Result<LinearIssueUpdateResult, LinearBidirectionalError> {
            self.inner.update_issue(input).await
        }

        async fn get_issue(
            &self,
            linear_issue_id: &str,
        ) -> Result<Option<LinearIssueSnapshot>, LinearBidirectionalError> {
            self.inner.get_issue(linear_issue_id).await
        }

        async fn fetch_catchup_issues(
            &self,
            since: chrono::DateTime<Utc>,
            limit: usize,
            max_pages: usize,
        ) -> Result<Vec<NormalizedLinearEvent>, LinearBidirectionalError> {
            self.entered.notify_one();
            self.release.notified().await;
            self.inner
                .fetch_catchup_issues(since, limit, max_pages)
                .await
        }
    }

    let entered = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let graphql = Arc::new(GatedCatchupGraphql {
        inner: InMemoryLinearGraphqlClient::default(),
        entered: Arc::clone(&entered),
        release: Arc::clone(&release),
    });
    let store = Arc::new(InMemorySyncStore::default());
    let (notif_tx, mut notif_rx) = mpsc::channel(32);
    let engine = LinearSyncEngine::new(
        LinearSyncConfig::default(),
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine")
    .with_notifications(notif_tx);

    // 1. Concurrent `mark_degraded` while `reconcile_after_reconnect` is in-flight MUST keep
    //    health Degraded and emit NO `HealthChanged -> Healthy` notification.
    engine.mark_degraded("initial disconnect");
    let engine_bg = engine.clone();
    let reconcile_task =
        tokio::spawn(async move { engine_bg.reconcile_after_reconnect(None).await });

    entered.notified().await;
    assert_eq!(engine.health(), SyncHealth::Reconciling);
    engine.mark_degraded("second disconnect mid-reconcile");
    assert_eq!(engine.health(), SyncHealth::Degraded);
    release.notify_one();

    reconcile_task
        .await
        .expect("join")
        .expect("reconcile completes cleanly without promoting to Healthy");
    assert_eq!(engine.health(), SyncHealth::Degraded);
    assert!(!engine.can_dispatch_new_work());

    let mut notifications = Vec::new();
    while let Ok(item) = notif_rx.try_recv() {
        notifications.push(item);
    }
    assert!(
        !notifications.iter().any(|n| matches!(
            n,
            SyncNotification::HealthChanged {
                current: SyncHealth::Healthy,
                ..
            }
        )),
        "must not emit HealthChanged -> Healthy when degraded mid-reconcile: {notifications:?}"
    );

    // 2. Cancelling/dropping `reconcile_after_reconnect` mid-flight MUST restore `Degraded` via
    //    `ReconcilingHealthGuard` so health never wedges in `Reconciling`.
    let engine_cancel = engine.clone();
    let cancel_task =
        tokio::spawn(async move { engine_cancel.reconcile_after_reconnect(None).await });
    entered.notified().await;
    assert_eq!(engine.health(), SyncHealth::Reconciling);
    cancel_task.abort();
    let _ = cancel_task.await;
    assert_eq!(engine.health(), SyncHealth::Degraded);
    assert!(!engine.can_dispatch_new_work());

    let mut cancel_notifs = Vec::new();
    while let Ok(item) = notif_rx.try_recv() {
        cancel_notifs.push(item);
    }
    assert!(cancel_notifs.iter().any(|n| matches!(
        n,
        SyncNotification::HealthChanged {
            previous: SyncHealth::Reconciling,
            current: SyncHealth::Degraded,
            ..
        }
    )));
}

#[tokio::test]
async fn stale_catchup_events_do_not_drop_buffered_outbox_or_fire_false_conflicts() {
    struct CustomCatchupGraphql {
        inner: InMemoryLinearGraphqlClient,
        catchup_events: Mutex<Vec<NormalizedLinearEvent>>,
    }

    #[async_trait::async_trait]
    impl LinearGraphqlClient for CustomCatchupGraphql {
        async fn list_team_workflow_states(
            &self,
            linear_team_id: &str,
        ) -> Result<Vec<LinearWorkflowState>, LinearBidirectionalError> {
            self.inner.list_team_workflow_states(linear_team_id).await
        }

        async fn create_workflow_state(
            &self,
            input: CreateWorkflowStateInput,
        ) -> Result<LinearWorkflowState, LinearBidirectionalError> {
            self.inner.create_workflow_state(input).await
        }

        async fn update_issue(
            &self,
            input: UpdateLinearIssueInput,
        ) -> Result<LinearIssueUpdateResult, LinearBidirectionalError> {
            self.inner.update_issue(input).await
        }

        async fn get_issue(
            &self,
            linear_issue_id: &str,
        ) -> Result<Option<LinearIssueSnapshot>, LinearBidirectionalError> {
            self.inner.get_issue(linear_issue_id).await
        }

        async fn fetch_catchup_issues(
            &self,
            _since: chrono::DateTime<Utc>,
            _limit: usize,
            _max_pages: usize,
        ) -> Result<Vec<NormalizedLinearEvent>, LinearBidirectionalError> {
            Ok(self.catchup_events.lock().unwrap().clone())
        }
    }

    let graphql = Arc::new(CustomCatchupGraphql {
        inner: InMemoryLinearGraphqlClient::default(),
        catchup_events: Mutex::new(Vec::new()),
    });
    graphql
        .inner
        .set_team_states("lin-team-stale", standard_five_states());
    let store = Arc::new(InMemorySyncStore::default());
    let engine = LinearSyncEngine::new(
        LinearSyncConfig::default(),
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine");

    let org = OrgId::new("org_stale_cu").unwrap();
    let team = TeamId::new("team_stale_cu").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-stale", None)
        .await
        .expect("enroll");

    // Ticket A tests stale catch-up matching the buffered target (`InReview`).
    // Ticket B tests stale catch-up matching an older non-target stage (`Backlog`).
    let t_base = Utc::now() - ChronoDuration::seconds(60);
    for (tid, lid) in [
        ("tkt_stale_match", "lin-stale-match"),
        ("tkt_stale_diff", "lin-stale-diff"),
    ] {
        store.insert_ticket(make_ticket(
            &org,
            tid,
            Some(lid),
            TicketStage::Ready,
            TicketKind::Code,
        ));
        graphql.inner.upsert_issue(LinearIssueSnapshot {
            id: lid.into(),
            team_id: Some("lin-team-stale".into()),
            project_id: None,
            state_id: Some("st-ready".into()),
            state_name: None,
            state_type: None,
            assignee_id: None,
            delegate_id: None,
            title: Some(tid.into()),
            description: None,
            updated_at: t_base,
        });
    }

    // Advance `last_applied_updated_at` on both tickets via healthy push `Ready -> InProgress`.
    let tkt_match = TicketId::new("tkt_stale_match").unwrap();
    let tkt_diff = TicketId::new("tkt_stale_diff").unwrap();
    let pushed_a = engine
        .push_stage_transition(&org, &team, &tkt_match, TicketStage::InProgress)
        .await
        .expect("push A InProgress");
    let pushed_b = engine
        .push_stage_transition(&org, &team, &tkt_diff, TicketStage::InProgress)
        .await
        .expect("push B InProgress");
    let ts_a = match pushed_a {
        OutboundSyncOutcome::Pushed { updated_at, .. } => updated_at.expect("ts_a"),
        other => panic!("unexpected {other:?}"),
    };
    let ts_b = match pushed_b {
        OutboundSyncOutcome::Pushed { updated_at, .. } => updated_at.expect("ts_b"),
        other => panic!("unexpected {other:?}"),
    };
    store.insert_execution(make_running_execution(
        &org,
        "exec_stale_diff",
        "tkt_stale_diff",
    ));

    // Enter outage and buffer `InProgress -> InReview` for both tickets.
    engine.mark_degraded("outage for stale catchup test");
    for tid in [&tkt_match, &tkt_diff] {
        assert!(matches!(
            engine
                .push_stage_transition(&org, &team, tid, TicketStage::InReview)
                .await
                .expect("buffer InReview"),
            OutboundSyncOutcome::BufferedDuringOutage { .. }
        ));
    }

    // Queue stale catch-up events (`updated_at < ts_a` / `ts_b`):
    // - For A: stale `st-in-review` (matches buffered target) MUST NOT falsely mark converged!
    // - For B: stale `st-backlog` (mismatched stage) MUST NOT fire false conflict or Stop Ticket!
    let stale_a_ts = ts_a - ChronoDuration::seconds(20);
    let stale_b_ts = ts_b - ChronoDuration::seconds(20);
    *graphql.catchup_events.lock().unwrap() = vec![
        NormalizedLinearEvent {
            dedupe_key: NormalizedLinearEvent::build_dedupe_key(
                ResourceKind::Issue,
                "lin-stale-match",
                stale_a_ts,
            ),
            resource: ResourceKind::Issue,
            action: "update".into(),
            entity_id: "lin-stale-match".into(),
            created_at: None,
            updated_at: stale_a_ts,
            has_server_timestamp: true,
            has_updated_at: true,
            observed_at: Utc::now(),
            source: EventSource::CatchUpQuery,
            field_shape: vec!["id".into(), "state".into(), "team".into()],
            issue: Some(LinearIssueEventSnapshot {
                team_id: Some("lin-team-stale".into()),
                state_id: Some("st-in-review".into()),
                ..Default::default()
            }),
            comment: None,
            agent_session: None,
        },
        NormalizedLinearEvent {
            dedupe_key: NormalizedLinearEvent::build_dedupe_key(
                ResourceKind::Issue,
                "lin-stale-diff",
                stale_b_ts,
            ),
            resource: ResourceKind::Issue,
            action: "update".into(),
            entity_id: "lin-stale-diff".into(),
            created_at: None,
            updated_at: stale_b_ts,
            has_server_timestamp: true,
            has_updated_at: true,
            observed_at: Utc::now(),
            source: EventSource::CatchUpQuery,
            field_shape: vec!["id".into(), "state".into(), "team".into()],
            issue: Some(LinearIssueEventSnapshot {
                team_id: Some("lin-team-stale".into()),
                state_id: Some("st-backlog".into()),
                ..Default::default()
            }),
            comment: None,
            agent_session: None,
        },
    ];

    let report = engine
        .reconcile_after_reconnect(None)
        .await
        .expect("reconcile succeeds");
    assert_eq!(report.outbound_already_converged, 0);
    assert_eq!(report.outbound_flushed, 2);
    assert!(report.conflicts.is_empty());
    assert!(report.external_stops.is_empty());
    assert!(store.get_ticket_stop(&org, &tkt_diff).is_none());
    assert_eq!(
        graphql
            .inner
            .get_issue_sync("lin-stale-match")
            .unwrap()
            .state_id
            .as_deref(),
        Some("st-in-review")
    );
    assert_eq!(
        graphql
            .inner
            .get_issue_sync("lin-stale-diff")
            .unwrap()
            .state_id
            .as_deref(),
        Some("st-in-review")
    );
}

#[tokio::test]
async fn assignment_expectation_does_not_promote_untracked_assignee_and_rearms_default_actor() {
    let graphql = Arc::new(InMemoryLinearGraphqlClient::default());
    graphql.set_team_states("lin-team-assign", standard_five_states());
    let store = Arc::new(InMemorySyncStore::default());
    let cfg = LinearSyncConfig {
        dispatch_actor_id: Some("actor-dispatch-bot".into()),
        ..LinearSyncConfig::default()
    };
    let engine = LinearSyncEngine::new(cfg, Arc::clone(&graphql), Arc::clone(&store)).expect("eng");

    let org = OrgId::new("org_assign_rearm").unwrap();
    let team = TeamId::new("team_assign_rearm").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-assign", None)
        .await
        .expect("enroll");

    let tkt = make_ticket(
        &org,
        "tkt_assign_rearm",
        Some("lin-assign-rearm"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    store.insert_ticket(tkt.clone());
    store.insert_execution(make_running_execution(
        &org,
        "exec_assign_1",
        "tkt_assign_rearm",
    ));
    let mut ts = Utc::now() - ChronoDuration::seconds(30);
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-assign-rearm".into(),
        team_id: Some("lin-team-assign".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: None,
        state_type: None,
        assignee_id: Some("human-alice".into()),
        delegate_id: Some("actor-dispatch-bot".into()),
        title: Some("Assign".into()),
        description: None,
        updated_at: ts,
    });

    let make_event = |ts: chrono::DateTime<Utc>,
                      state_id: &str,
                      delegate_id: Option<&str>,
                      assignee_id: Option<&str>| NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-assign-rearm",
            ts,
        ),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-assign-rearm".into(),
        created_at: None,
        updated_at: ts,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-assign".into()),
            state_id: Some(state_id.into()),
            delegate_id: delegate_id.map(str::to_string),
            has_delegate_field: true,
            assignee_id: assignee_id.map(str::to_string),
            has_assignee_field: true,
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };

    // 1. External unassign of delegate (`delegate_id: None`) while human `assignee_id` is `"human-alice"`
    //    triggers `DelegateReassigned` Stop Ticket, and MUST NOT promote `"human-alice"` into
    //    `expected_assignee_id`.
    ts += ChronoDuration::seconds(2);
    let out1 = engine
        .handle_inbound_event(&make_event(ts, "st-in-progress", None, Some("human-alice")))
        .await
        .expect("unassign delegate");
    assert!(matches!(
        out1,
        InboundSyncOutcome::Applied {
            external_stop: Some(ref stop),
            ..
        } if matches!(stop.reason, ExternalStopReason::DelegateReassigned { .. })
    ));

    // 2. Subsequent human assignee change `"human-alice"` -> `"human-bob"` (with delegate still
    //    `None`) MUST NOT falsely trigger `AssigneeReassigned`.
    ts += ChronoDuration::seconds(2);
    let out2 = engine
        .handle_inbound_event(&make_event(ts, "st-in-progress", None, Some("human-bob")))
        .await
        .expect("human assignee change ignored");
    assert!(matches!(
        out2,
        InboundSyncOutcome::Applied {
            external_stop: None,
            ..
        }
    ));

    // 3. Re-delegating back to `actor-dispatch-bot` via inbound event MUST re-arm default actor
    //    enforcement so a subsequent external reassignment triggers `Stop Ticket` again.
    ts += ChronoDuration::seconds(2);
    let out3 = engine
        .handle_inbound_event(&make_event(
            ts,
            "st-in-progress",
            Some("actor-dispatch-bot"),
            Some("human-bob"),
        ))
        .await
        .expect("re-delegate to dispatch actor");
    assert!(matches!(
        out3,
        InboundSyncOutcome::Applied {
            external_stop: None,
            ..
        }
    ));
    ts += ChronoDuration::seconds(2);
    let out4 = engine
        .handle_inbound_event(&make_event(
            ts,
            "st-in-progress",
            Some("other-agent"),
            Some("human-bob"),
        ))
        .await
        .expect("subsequent reassignment triggers stop");
    assert!(matches!(
        out4,
        InboundSyncOutcome::Applied {
            external_stop: Some(ref stop),
            ..
        } if matches!(stop.reason, ExternalStopReason::DelegateReassigned { .. })
    ));

    // 4. Clear delegate to `None`, move to `Ready`, then re-enter `InProgress` via
    //    `push_stage_transition`: entering `InProgress` MUST re-arm `dispatch_actor_id` enforcement!
    ts += ChronoDuration::seconds(2);
    let _ = engine
        .handle_inbound_event(&make_event(ts, "st-ready", None, Some("human-bob")))
        .await
        .expect("move to Ready with delegate None");
    engine
        .push_stage_transition(&org, &team, &tkt.id, TicketStage::InProgress)
        .await
        .expect("re-enter InProgress");
    ts = Utc::now() + ChronoDuration::seconds(5);
    let out5 = engine
        .handle_inbound_event(&make_event(ts, "st-in-progress", None, Some("human-bob")))
        .await
        .expect("delegate mismatch after re-entering InProgress triggers stop");
    assert!(matches!(
        out5,
        InboundSyncOutcome::Applied {
            external_stop: Some(ref stop),
            ..
        } if matches!(stop.reason, ExternalStopReason::DelegateReassigned { .. })
    ));
}

#[tokio::test]
async fn reqwest_get_issue_entity_not_found_triggers_remote_deleted_and_malformed_fails_decode() {
    let app = Router::new().route(
        "/graphql",
        post(move |Json(body): Json<Value>| async move {
            let query = body.get("query").and_then(Value::as_str).unwrap_or("");
            if query.contains("DispatchGetIssue") {
                let id = body
                    .pointer("/variables/id")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                if id == "lin-deleted-err" {
                    Json(json!({
                        "errors": [{
                            "message": "Entity not found: Issue",
                            "path": ["issue"],
                            "extensions": { "type": "EntityNotFound" }
                        }],
                        "data": null
                    }))
                } else if id == "lin-nested-not-found" {
                    Json(json!({
                        "errors": [{
                            "message": "Entity not found: User",
                            "path": ["issue", "assignee"],
                            "extensions": { "type": "EntityNotFound" }
                        }],
                        "data": {
                            "issue": {
                                "id": "lin-nested-not-found",
                                "updatedAt": "2026-01-01T00:00:00Z",
                                "assignee": null
                            }
                        }
                    }))
                } else {
                    Json(json!({ "data": {} }))
                }
            } else if query.contains("issues(") {
                Json(json!({
                    "data": {
                        "issues": {
                            "nodes": [],
                            "pageInfo": { "hasNextPage": false, "endCursor": null }
                        }
                    }
                }))
            } else {
                Json(json!({ "data": {} }))
            }
        }),
    );

    let base_url = spawn_http_mock(app).await;
    let client = Arc::new(
        ReqwestLinearGraphqlClient::new(
            format!("{base_url}/graphql"),
            LinearAuth::personal_api_key(TEST_API_KEY),
            Duration::from_secs(5),
        )
        .expect("reqwest client"),
    );

    // Malformed `{"data":{}}` MUST fail with Decode error, never `Ok(None)`.
    let err = client
        .get_issue("lin-malformed")
        .await
        .expect_err("missing /data/issue must return Decode error");
    assert!(matches!(
        err,
        LinearBidirectionalError::Transport(LinearSyncError::Decode(_))
    ));

    // Nested `EntityNotFound` on `path: ["issue", "assignee"]` MUST remain a GraphQL error and
    // never be misclassified as `Ok(None)` / `RemoteIssueDeleted`.
    let nested_err = client
        .get_issue("lin-nested-not-found")
        .await
        .expect_err("nested EntityNotFound must remain GraphQl error");
    assert!(matches!(
        nested_err,
        LinearBidirectionalError::Transport(LinearSyncError::GraphQl(_))
    ));

    // Real Linear `EntityNotFound` error during outage flush MUST map to `Ok(None)`, triggering
    // `RemoteIssueDeleted` `Stop Ticket` + `OutageConflictReason::RemoteIssueMissing`.
    let store = Arc::new(InMemorySyncStore::default());
    let org = OrgId::new("org_not_found").unwrap();
    let team = TeamId::new("team_not_found").unwrap();
    upsert_stage_mapping(
        store.as_ref(),
        &LinearTeamStatusMapping {
            org_id: org.clone(),
            team_id: team.clone(),
            stage: TicketStage::InProgress,
            linear_state_id: "st-in-progress".into(),
            linear_state_name: "In Progress".into(),
            linear_state_type: "started".into(),
        },
    )
    .await
    .unwrap();
    upsert_stage_mapping(
        store.as_ref(),
        &LinearTeamStatusMapping {
            org_id: org.clone(),
            team_id: team.clone(),
            stage: TicketStage::InReview,
            linear_state_id: "st-in-review".into(),
            linear_state_name: "In Review".into(),
            linear_state_type: "started".into(),
        },
    )
    .await
    .unwrap();
    let engine = LinearSyncEngine::new(
        LinearSyncConfig::default(),
        Arc::clone(&client),
        Arc::clone(&store),
    )
    .expect("engine");
    engine.register_team_binding(org.clone(), team.clone(), "lin-team-nf");

    let tkt = make_ticket(
        &org,
        "tkt_nf_deleted",
        Some("lin-deleted-err"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    store.insert_ticket(tkt.clone());
    store.insert_execution(make_running_execution(
        &org,
        "exec_nf_deleted",
        "tkt_nf_deleted",
    ));

    engine.mark_degraded("disconnect before delete");
    assert!(matches!(
        engine
            .push_stage_transition(&org, &team, &tkt.id, TicketStage::InReview)
            .await
            .expect("buffered"),
        OutboundSyncOutcome::BufferedDuringOutage { .. }
    ));

    let report = engine
        .reconcile_after_reconnect(None)
        .await
        .expect("reconcile detects deleted issue");
    assert_eq!(report.conflicts.len(), 1);
    assert_eq!(
        report.conflicts[0].reason,
        OutageConflictReason::RemoteIssueMissing
    );
    assert_eq!(report.external_stops.len(), 1);
    assert!(matches!(
        report.external_stops[0].reason,
        ExternalStopReason::RemoteIssueDeleted { .. }
    ));
    assert!(store.get_ticket_stop(&org, &tkt.id).is_some());
}

#[tokio::test]
async fn re_enrolling_team_prunes_stale_linear_team_reverse_binding() {
    let graphql = Arc::new(InMemoryLinearGraphqlClient::default());
    graphql.set_team_states("lin-team-old", standard_five_states());
    graphql.set_team_states("lin-team-new", standard_five_states());
    let store = Arc::new(InMemorySyncStore::default());
    let engine = LinearSyncEngine::new(
        LinearSyncConfig::default(),
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine");

    let org = OrgId::new("org_rebind").unwrap();
    let team = TeamId::new("team_rebind").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-old", None)
        .await
        .expect("enroll old");
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-new", None)
        .await
        .expect("enroll new");

    let stale_team_event = NormalizedLinearEvent {
        dedupe_key: "stale-team-event".into(),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-rebind-1".into(),
        created_at: None,
        updated_at: Utc::now(),
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-old".into()),
            state_id: Some("st-ready".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    assert!(matches!(
        engine
            .handle_inbound_event(&stale_team_event)
            .await
            .expect("stale team ignored"),
        InboundSyncOutcome::IgnoredUnenrolledTeam {
            linear_team_id: Some(ref id),
        } if id == "lin-team-old"
    ));
}

#[tokio::test]
async fn tracked_assignment_provenance_rearms_default_actor_without_mutating_explicit_registrations()
 {
    let graphql = Arc::new(InMemoryLinearGraphqlClient::default());
    graphql.set_team_states("lin-team-prov", standard_five_states());
    let store = Arc::new(InMemorySyncStore::default());
    let cfg = LinearSyncConfig {
        dispatch_actor_id: Some("actor-dispatch-bot".into()),
        ..LinearSyncConfig::default()
    };
    let engine = LinearSyncEngine::new(cfg, Arc::clone(&graphql), Arc::clone(&store)).expect("eng");

    let org = OrgId::new("org_prov").unwrap();
    let team = TeamId::new("team_prov").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-prov", None)
        .await
        .expect("enroll");

    let make_event = |entity_id: &str,
                      ts: chrono::DateTime<Utc>,
                      state_id: &str,
                      delegate_id: Option<&str>,
                      assignee_id: Option<&str>| NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(ResourceKind::Issue, entity_id, ts),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: entity_id.into(),
        created_at: None,
        updated_at: ts,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-prov".into()),
            state_id: Some(state_id.into()),
            delegate_id: delegate_id.map(str::to_string),
            has_delegate_field: true,
            assignee_id: assignee_id.map(str::to_string),
            has_assignee_field: true,
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };

    // (a) Untracked ticket reassigned to a foreign delegate (`"other-agent"`), then re-entering
    // `InProgress` via `push_stage_transition` MUST re-arm `dispatch_actor_id` (even though
    // `expected_delegate_id` was `Some("other-agent")`, not `None`).
    let tkt_a = make_ticket(
        &org,
        "tkt_prov_a",
        Some("lin-prov-a"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    store.insert_ticket(tkt_a.clone());
    store.insert_execution(make_running_execution(&org, "exec_prov_a", "tkt_prov_a"));
    let mut ts_a = Utc::now() - ChronoDuration::seconds(30);
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-prov-a".into(),
        team_id: Some("lin-team-prov".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: Some("actor-dispatch-bot".into()),
        title: Some("Prov A".into()),
        description: None,
        updated_at: ts_a,
    });

    ts_a += ChronoDuration::seconds(2);
    let out_a1 = engine
        .handle_inbound_event(&make_event(
            "lin-prov-a",
            ts_a,
            "st-in-progress",
            Some("other-agent"),
            None,
        ))
        .await
        .expect("foreign delegate stops");
    assert!(matches!(
        out_a1,
        InboundSyncOutcome::Applied {
            external_stop: Some(ref stop),
            ..
        } if matches!(
            stop.reason,
            ExternalStopReason::DelegateReassigned {
                expected_delegate: Some(ref exp),
                observed_delegate: Some(ref obs),
            } if exp == "actor-dispatch-bot" && obs == "other-agent"
        )
    ));

    // Move to Ready while still on `"other-agent"`, then push Ready -> InProgress.
    ts_a += ChronoDuration::seconds(2);
    let _ = engine
        .handle_inbound_event(&make_event(
            "lin-prov-a",
            ts_a,
            "st-ready",
            Some("other-agent"),
            None,
        ))
        .await
        .expect("move to Ready");
    engine
        .push_stage_transition(&org, &team, &tkt_a.id, TicketStage::InProgress)
        .await
        .expect("re-enter InProgress re-arms default actor");

    // Subsequent inbound event still carrying `"other-agent"` MUST now trigger `DelegateReassigned`
    // expecting `Some("actor-dispatch-bot")` (proving `"other-agent"` was cleared on re-entry).
    ts_a = Utc::now() + ChronoDuration::seconds(5);
    let out_a2 = engine
        .handle_inbound_event(&make_event(
            "lin-prov-a",
            ts_a,
            "st-in-progress",
            Some("other-agent"),
            None,
        ))
        .await
        .expect("re-armed default actor catches foreign delegate");
    assert!(matches!(
        out_a2,
        InboundSyncOutcome::Applied {
            external_stop: Some(ref stop),
            ..
        } if matches!(
            stop.reason,
            ExternalStopReason::DelegateReassigned {
                expected_delegate: Some(ref exp),
                observed_delegate: Some(ref obs),
            } if exp == "actor-dispatch-bot" && obs == "other-agent"
        )
    ));

    // (b) Explicit assignee-only `register_ticket_assignment` (`expected_delegate_id: None`,
    // `expected_assignee_id: Some("human-alice")`) MUST NEVER be mutated to enforce `actor_id`
    // even on entering `InProgress` or receiving `delegate_id: Some("actor-dispatch-bot")`.
    let tkt_b = make_ticket(
        &org,
        "tkt_prov_b",
        Some("lin-prov-b"),
        TicketStage::Ready,
        TicketKind::Code,
    );
    store.insert_ticket(tkt_b.clone());
    store.insert_execution(make_running_execution(&org, "exec_prov_b", "tkt_prov_b"));
    let mut ts_b = Utc::now() - ChronoDuration::seconds(30);
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-prov-b".into(),
        team_id: Some("lin-team-prov".into()),
        project_id: None,
        state_id: Some("st-ready".into()),
        state_name: None,
        state_type: None,
        assignee_id: Some("human-alice".into()),
        delegate_id: None,
        title: Some("Prov B".into()),
        description: None,
        updated_at: ts_b,
    });
    engine.register_ticket_assignment(
        "lin-prov-b",
        TicketAssignmentExpectation {
            expected_delegate_id: None,
            expected_assignee_id: Some("human-alice".into()),
        },
    );

    engine
        .push_stage_transition(&org, &team, &tkt_b.id, TicketStage::InProgress)
        .await
        .expect("push InProgress");

    // Inbound event with `delegate_id: Some("actor-dispatch-bot")` and same assignee MUST NOT
    // promote `expected_delegate_id` on an explicit assignee-only registration.
    ts_b = Utc::now() + ChronoDuration::seconds(5);
    let out_b1 = engine
        .handle_inbound_event(&make_event(
            "lin-prov-b",
            ts_b,
            "st-in-progress",
            Some("actor-dispatch-bot"),
            Some("human-alice"),
        ))
        .await
        .expect("same assignee ok");
    assert!(matches!(
        out_b1,
        InboundSyncOutcome::Applied {
            external_stop: None,
            ..
        }
    ));

    // Later delegate change to `"someone-else"` (with `"human-alice"` unchanged) MUST NOT trigger
    // `DelegateReassigned` because `expected_delegate_id` remained `None`.
    ts_b += ChronoDuration::seconds(2);
    let out_b2 = engine
        .handle_inbound_event(&make_event(
            "lin-prov-b",
            ts_b,
            "st-in-progress",
            Some("someone-else"),
            Some("human-alice"),
        ))
        .await
        .expect("delegate still untracked");
    assert!(matches!(
        out_b2,
        InboundSyncOutcome::Applied {
            external_stop: None,
            ..
        }
    ));

    // Changing assignee `"human-alice"` -> `"human-bob"` MUST still trigger `AssigneeReassigned`.
    ts_b += ChronoDuration::seconds(2);
    let out_b3 = engine
        .handle_inbound_event(&make_event(
            "lin-prov-b",
            ts_b,
            "st-in-progress",
            Some("someone-else"),
            Some("human-bob"),
        ))
        .await
        .expect("explicit assignee still enforced");
    assert!(matches!(
        out_b3,
        InboundSyncOutcome::Applied {
            external_stop: Some(ref stop),
            ..
        } if matches!(stop.reason, ExternalStopReason::AssigneeReassigned { .. })
    ));

    // (c) Simultaneous delegate restore (`delegate_id == Some("actor-dispatch-bot")`) on a
    // default-actor-tracked ticket that was previously reassigned to `"other-agent"` (where
    // `reassignment_reason.is_some()` is true on the restoring event AND `assignee_id` also
    // changes) MUST cleanly re-arm back to default-actor tracking (removing the pinned entry so
    // non-`InProgress` `delegate_id: None` does not false-stop, while `InProgress` enforces
    // `actor-dispatch-bot`).
    let tkt_c = make_ticket(
        &org,
        "tkt_prov_c",
        Some("lin-prov-c"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    store.insert_ticket(tkt_c.clone());
    store.insert_execution(make_running_execution(&org, "exec_prov_c", "tkt_prov_c"));
    let mut ts_c = Utc::now() - ChronoDuration::seconds(30);
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-prov-c".into(),
        team_id: Some("lin-team-prov".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: None,
        state_type: None,
        assignee_id: Some("human-alice".into()),
        delegate_id: Some("actor-dispatch-bot".into()),
        title: Some("Prov C".into()),
        description: None,
        updated_at: ts_c,
    });

    // Reassign to `"other-agent"` first.
    ts_c += ChronoDuration::seconds(2);
    let _ = engine
        .handle_inbound_event(&make_event(
            "lin-prov-c",
            ts_c,
            "st-in-progress",
            Some("other-agent"),
            Some("human-alice"),
        ))
        .await
        .expect("reassign to other-agent");

    // Simultaneously restore delegate back to `"actor-dispatch-bot"` and change human assignee
    // to `"human-bob"`: `reassignment_reason` is `Some(DelegateReassigned)` here, and unconditional
    // `rearm_default_actor_from_snapshot` MUST still re-arm cleanly!
    ts_c += ChronoDuration::seconds(2);
    let _ = engine
        .handle_inbound_event(&make_event(
            "lin-prov-c",
            ts_c,
            "st-in-progress",
            Some("actor-dispatch-bot"),
            Some("human-bob"),
        ))
        .await
        .expect("restore dispatch actor + assignee change");

    // Subsequent external reassignment to `"third-agent"` MUST fire `DelegateReassigned` expecting
    // `Some("actor-dispatch-bot")`, and human assignee change to `"human-carol"` with
    // `actor-dispatch-bot` still delegated MUST NOT false-stop.
    ts_c += ChronoDuration::seconds(2);
    let out_c_assignee = engine
        .handle_inbound_event(&make_event(
            "lin-prov-c",
            ts_c,
            "st-in-progress",
            Some("actor-dispatch-bot"),
            Some("human-carol"),
        ))
        .await
        .expect("human assignee remains untracked");
    assert!(matches!(
        out_c_assignee,
        InboundSyncOutcome::Applied {
            external_stop: None,
            ..
        }
    ));

    ts_c += ChronoDuration::seconds(2);
    let out_c_third = engine
        .handle_inbound_event(&make_event(
            "lin-prov-c",
            ts_c,
            "st-in-progress",
            Some("third-agent"),
            Some("human-carol"),
        ))
        .await
        .expect("re-armed default actor catches third-agent");
    assert!(matches!(
        out_c_third,
        InboundSyncOutcome::Applied {
            external_stop: Some(ref stop),
            ..
        } if matches!(
            stop.reason,
            ExternalStopReason::DelegateReassigned {
                expected_delegate: Some(ref exp),
                observed_delegate: Some(ref obs),
            } if exp == "actor-dispatch-bot" && obs == "third-agent"
        )
    ));
}

#[tokio::test]
async fn live_inbound_delete_and_remove_events_trigger_remote_issue_deleted_stop() {
    let graphql = Arc::new(InMemoryLinearGraphqlClient::default());
    graphql.set_team_states("lin-team-del", standard_five_states());
    let store = Arc::new(InMemorySyncStore::default());
    let (notif_tx, mut notif_rx) = mpsc::channel(32);
    let engine = LinearSyncEngine::new(
        LinearSyncConfig::default(),
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine")
    .with_notifications(notif_tx);

    let org = OrgId::new("org_live_del").unwrap();
    let team = TeamId::new("team_live_del").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-del", None)
        .await
        .expect("enroll");

    // Case A: slim `remove` event (`issue: None`, no team/state) with a buffered outage mutation.
    let tkt_slim = make_ticket(
        &org,
        "tkt_del_slim",
        Some("lin-del-slim"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    store.insert_ticket(tkt_slim.clone());
    store.insert_execution(make_running_execution(
        &org,
        "exec_del_slim",
        "tkt_del_slim",
    ));
    engine.mark_degraded("temporary outage");
    engine
        .push_stage_transition(&org, &team, &tkt_slim.id, TicketStage::InReview)
        .await
        .expect("buffer outage transition");
    assert_eq!(engine.buffered_outbound_count(), 1);

    let t1 = Utc::now();
    let slim_remove = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-del-slim",
            t1,
        ),
        resource: ResourceKind::Issue,
        action: "remove".into(),
        entity_id: "lin-del-slim".into(),
        created_at: None,
        updated_at: t1,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into()],
        issue: None,
        comment: None,
        agent_session: None,
    };
    let out_slim = engine
        .handle_inbound_event(&slim_remove)
        .await
        .expect("slim remove stops ticket");
    assert!(matches!(
        out_slim,
        InboundSyncOutcome::RemoteIssueDeleted {
            ref ticket_id,
            external_stop: Some(ref stop),
            ..
        } if *ticket_id == tkt_slim.id
            && matches!(stop.reason, ExternalStopReason::RemoteIssueDeleted { previous: TicketStage::InProgress })
    ));
    assert!(store.get_ticket_stop(&org, &tkt_slim.id).is_some());
    assert_eq!(engine.buffered_outbound_count(), 0);
    assert!(store.list_outage_mutations().await.unwrap().is_empty());

    // Case B: full `delete` event carrying pre-deletion `state` (`st-in-progress`) MUST still
    // trigger `RemoteIssueDeleted` rather than normal `Applied` stage handling.
    let tkt_full = make_ticket(
        &org,
        "tkt_del_full",
        Some("lin-del-full"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    store.insert_ticket(tkt_full.clone());
    store.insert_execution(make_running_execution(
        &org,
        "exec_del_full",
        "tkt_del_full",
    ));

    let t2 = t1 + ChronoDuration::seconds(2);
    let full_delete = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-del-full",
            t2,
        ),
        resource: ResourceKind::Issue,
        action: "DELETE".into(),
        entity_id: "lin-del-full".into(),
        created_at: None,
        updated_at: t2,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-del".into()),
            state_id: Some("st-in-progress".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    let out_full = engine
        .handle_inbound_event(&full_delete)
        .await
        .expect("full delete stops ticket");
    assert!(matches!(
        out_full,
        InboundSyncOutcome::RemoteIssueDeleted {
            ref ticket_id,
            external_stop: Some(ref stop),
            ..
        } if *ticket_id == tkt_full.id
            && matches!(stop.reason, ExternalStopReason::RemoteIssueDeleted { previous: TicketStage::InProgress })
    ));
    assert!(store.get_ticket_stop(&org, &tkt_full.id).is_some());

    // Case C: slim `update` event whose `get_issue` hydration returns `Ok(None)` MUST trigger
    // `RemoteIssueDeleted` instead of `IgnoredMissingIssueState`.
    let tkt_hyd = make_ticket(
        &org,
        "tkt_del_hyd",
        Some("lin-del-hyd"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    store.insert_ticket(tkt_hyd.clone());
    store.insert_execution(make_running_execution(&org, "exec_del_hyd", "tkt_del_hyd"));

    let t3 = t2 + ChronoDuration::seconds(2);
    let slim_update_missing = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(ResourceKind::Issue, "lin-del-hyd", t3),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-del-hyd".into(),
        created_at: None,
        updated_at: t3,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into()],
        issue: None,
        comment: None,
        agent_session: None,
    };
    let out_hyd = engine
        .handle_inbound_event(&slim_update_missing)
        .await
        .expect("missing hydrated issue stops ticket");
    assert!(matches!(
        out_hyd,
        InboundSyncOutcome::RemoteIssueDeleted {
            ref ticket_id,
            external_stop: Some(ref stop),
            ..
        } if *ticket_id == tkt_hyd.id
            && matches!(stop.reason, ExternalStopReason::RemoteIssueDeleted { previous: TicketStage::InProgress })
    ));
    assert!(store.get_ticket_stop(&org, &tkt_hyd.id).is_some());
    assert_eq!(engine.last_issue_watermark(), Some(t3));

    let mut stop_notifs = 0usize;
    while let Ok(notif) = notif_rx.try_recv() {
        if matches!(
            notif,
            SyncNotification::ExternalStopTriggered(ref s)
                if matches!(s.reason, ExternalStopReason::RemoteIssueDeleted { .. })
        ) {
            stop_notifs += 1;
        }
    }
    assert_eq!(stop_notifs, 3);
}

#[tokio::test]
async fn live_inbound_non_stage_edit_preserves_buffered_outage_transition_without_false_stop() {
    let graphql = Arc::new(InMemoryLinearGraphqlClient::default());
    graphql.set_team_states("lin-team-buf", standard_five_states());
    let store = Arc::new(InMemorySyncStore::default());
    let engine = LinearSyncEngine::new(
        LinearSyncConfig::default(),
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine");

    let org = OrgId::new("org_buf_live").unwrap();
    let team = TeamId::new("team_buf_live").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-buf", None)
        .await
        .expect("enroll");

    let tkt = make_ticket(
        &org,
        "tkt_buf_live",
        Some("lin-buf-live"),
        TicketStage::Ready,
        TicketKind::Code,
    );
    store.insert_ticket(tkt.clone());
    let t0 = Utc::now() - ChronoDuration::seconds(30);
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-buf-live".into(),
        team_id: Some("lin-team-buf".into()),
        project_id: None,
        state_id: Some("st-ready".into()),
        state_name: Some("Todo".into()),
        state_type: Some("unstarted".into()),
        assignee_id: None,
        delegate_id: None,
        title: Some(tkt.title.clone()),
        description: Some(tkt.description.clone()),
        updated_at: t0,
    });

    // Buffer Ready -> InProgress during outage and start an active run locally while Linear is
    // still at `st-ready`.
    engine.mark_degraded("outage before live metadata edit");
    assert!(matches!(
        engine
            .push_stage_transition(&org, &team, &tkt.id, TicketStage::InProgress)
            .await
            .expect("buffered InProgress"),
        OutboundSyncOutcome::BufferedDuringOutage {
            stage: TicketStage::InProgress,
            ..
        }
    ));
    store.insert_execution(make_running_execution(
        &org,
        "exec_buf_live",
        "tkt_buf_live",
    ));

    // Live inbound non-stage metadata edit arrives while Linear still shows `st-ready`.
    let t1 = t0 + ChronoDuration::seconds(10);
    let live_meta_edit = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::Issue,
            "lin-buf-live",
            t1,
        ),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-buf-live".into(),
        created_at: None,
        updated_at: t1,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into(), "title".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-buf".into()),
            state_id: Some("st-ready".into()),
            title: Some("Renamed during outage".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    let out = engine
        .handle_inbound_event(&live_meta_edit)
        .await
        .expect("metadata edit preserves buffered InProgress");
    assert!(matches!(
        out,
        InboundSyncOutcome::Applied {
            previous_stage: TicketStage::InProgress,
            current_stage: TicketStage::InProgress,
            metadata_updated: true,
            external_stop: None,
            ..
        }
    ));
    let persisted = store.get_ticket_sync(&org, &tkt.id).unwrap();
    assert_eq!(persisted.workflow.stage(), TicketStage::InProgress);
    assert_eq!(persisted.title, "Renamed during outage");
    assert!(store.get_ticket_stop(&org, &tkt.id).is_none());
    assert_eq!(engine.buffered_outbound_count(), 1);

    // Reconnect flushes the buffered `Ready -> InProgress` transition cleanly to Linear.
    let report = engine
        .reconcile_after_reconnect(None)
        .await
        .expect("reconcile flushes buffered InProgress");
    assert_eq!(report.outbound_flushed, 1);
    assert!(report.conflicts.is_empty());
    assert!(report.external_stops.is_empty());
    assert_eq!(
        graphql
            .get_issue_sync("lin-buf-live")
            .unwrap()
            .state_id
            .as_deref(),
        Some("st-in-progress")
    );
}

#[tokio::test]
async fn transient_http_200_graphql_errors_preserve_outbox_and_keep_degraded() {
    let phase = Arc::new(Mutex::new(0u32));
    let phase_clone = Arc::clone(&phase);
    let app = Router::new().route(
        "/graphql",
        post(move |Json(body): Json<Value>| {
            let phase = Arc::clone(&phase_clone);
            async move {
                let query = body.get("query").and_then(Value::as_str).unwrap_or("");
                let current_phase = *phase.lock().unwrap();
                if query.contains("issues(") {
                    Json(json!({
                        "data": {
                            "issues": {
                                "nodes": [],
                                "pageInfo": { "hasNextPage": false, "endCursor": null }
                            }
                        }
                    }))
                } else if query.contains("DispatchGetIssue") {
                    if current_phase == 0 {
                        Json(json!({
                            "errors": [{
                                "message": "Rate limit exceeded",
                                "extensions": { "code": "RATELIMITED" }
                            }],
                            "data": null
                        }))
                    } else {
                        Json(json!({
                            "data": {
                                "issue": {
                                    "id": "lin-gql-transient",
                                    "title": "Transient GQL",
                                    "description": "Initial",
                                    "updatedAt": "2026-01-01T00:00:00Z",
                                    "state": { "id": "st-in-progress", "name": "In Progress", "type": "started" },
                                    "assignee": null,
                                    "delegate": null,
                                    "project": null,
                                    "team": { "id": "lin-team-gql" }
                                }
                            }
                        }))
                    }
                } else if query.contains("DispatchIssueUpdate") {
                    if current_phase == 1 {
                        Json(json!({
                            "errors": [{
                                "message": "Unexpected server error",
                                "extensions": { "code": "INTERNAL_SERVER_ERROR" }
                            }],
                            "data": null
                        }))
                    } else {
                        Json(json!({
                            "data": {
                                "issueUpdate": {
                                    "success": true,
                                    "issue": {
                                        "id": "lin-gql-transient",
                                        "updatedAt": "2026-01-01T00:05:00Z",
                                        "state": { "id": "st-in-review", "name": "In Review", "type": "started" }
                                    }
                                }
                            }
                        }))
                    }
                } else {
                    Json(json!({ "data": {} }))
                }
            }
        }),
    );

    let base_url = spawn_http_mock(app).await;
    let client = Arc::new(
        ReqwestLinearGraphqlClient::new(
            format!("{base_url}/graphql"),
            LinearAuth::personal_api_key(TEST_API_KEY),
            Duration::from_secs(5),
        )
        .expect("client"),
    );
    let store = Arc::new(InMemorySyncStore::default());
    let org = OrgId::new("org_gql_tr").unwrap();
    let team = TeamId::new("team_gql_tr").unwrap();
    for (stage, sid, sname) in [
        (TicketStage::InProgress, "st-in-progress", "In Progress"),
        (TicketStage::InReview, "st-in-review", "In Review"),
    ] {
        upsert_stage_mapping(
            store.as_ref(),
            &LinearTeamStatusMapping {
                org_id: org.clone(),
                team_id: team.clone(),
                stage,
                linear_state_id: sid.into(),
                linear_state_name: sname.into(),
                linear_state_type: "started".into(),
            },
        )
        .await
        .unwrap();
    }
    let engine = LinearSyncEngine::new(
        LinearSyncConfig::default(),
        Arc::clone(&client),
        Arc::clone(&store),
    )
    .expect("engine");
    engine.register_team_binding(org.clone(), team.clone(), "lin-team-gql");

    let tkt = make_ticket(
        &org,
        "tkt_gql_tr",
        Some("lin-gql-transient"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    store.insert_ticket(tkt.clone());
    engine.mark_degraded("outage");
    engine
        .push_stage_transition(&org, &team, &tkt.id, TicketStage::InReview)
        .await
        .expect("buffered");
    assert_eq!(engine.buffered_outbound_count(), 1);

    // Phase 0: HTTP-200 `RATELIMITED` during `get_issue` MUST abort reconcile, keep outbox row,
    // and leave health `Degraded`.
    let err0 = engine
        .reconcile_after_reconnect(None)
        .await
        .expect_err("RATELIMITED must abort reconcile");
    assert!(err0.is_transient_transport_error());
    assert_eq!(engine.health(), SyncHealth::Degraded);
    assert_eq!(engine.buffered_outbound_count(), 1);
    assert_eq!(store.list_outage_mutations().await.unwrap().len(), 1);

    // Phase 1: HTTP-200 `INTERNAL_SERVER_ERROR` during `update_issue` MUST also abort reconcile,
    // keep outbox row, and leave health `Degraded`.
    *phase.lock().unwrap() = 1;
    let err1 = engine
        .reconcile_after_reconnect(None)
        .await
        .expect_err("INTERNAL_SERVER_ERROR must abort reconcile");
    assert!(err1.is_transient_transport_error());
    assert_eq!(engine.health(), SyncHealth::Degraded);
    assert_eq!(engine.buffered_outbound_count(), 1);
    assert_eq!(store.list_outage_mutations().await.unwrap().len(), 1);

    // Phase 2: Once Linear recovers, reconnect flushes cleanly and transitions to `Healthy`.
    *phase.lock().unwrap() = 2;
    let report = engine
        .reconcile_after_reconnect(None)
        .await
        .expect("recovered reconcile succeeds");
    assert_eq!(report.outbound_flushed, 1);
    assert!(report.permanent_failures.is_empty());
    assert_eq!(engine.health(), SyncHealth::Healthy);
    assert_eq!(engine.buffered_outbound_count(), 0);
    assert!(store.list_outage_mutations().await.unwrap().is_empty());
}

#[tokio::test]
async fn reconcile_pending_local_repairs_applies_diverged_remote_outside_catchup_and_stops_deleted_issue()
 {
    let graphql = Arc::new(InMemoryLinearGraphqlClient::default());
    graphql.set_team_states("lin-team-rep", standard_five_states());
    let mem_store = Arc::new(InMemorySyncStore::default());
    let store = Arc::new(FaultySyncStore::new(Arc::clone(&mem_store)));
    let engine = LinearSyncEngine::new(
        LinearSyncConfig::default(),
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine");

    let org = OrgId::new("org_rep_div").unwrap();
    let team = TeamId::new("team_rep_div").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-rep", None)
        .await
        .expect("enroll");

    // Ticket A: pending repair armed, then Linear diverges to `Backlog` at `t_div`, and reconnect
    // passes `since_override` AFTER `t_div` so catch-up returns 0 events.
    let tkt_div = make_ticket(
        &org,
        "tkt_rep_div",
        Some("lin-rep-div"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    mem_store.insert_ticket(tkt_div.clone());
    mem_store.insert_execution(make_running_execution(&org, "exec_rep_div", "tkt_rep_div"));
    let t0 = Utc::now() - ChronoDuration::seconds(60);
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-rep-div".into(),
        team_id: Some("lin-team-rep".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: None,
        title: Some("Div".into()),
        description: None,
        updated_at: t0,
    });

    // Ticket B: pending repair armed, then Linear deletes the issue during disconnect.
    let tkt_del = make_ticket(
        &org,
        "tkt_rep_del",
        Some("lin-rep-del"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    mem_store.insert_ticket(tkt_del.clone());
    mem_store.insert_execution(make_running_execution(&org, "exec_rep_del", "tkt_rep_del"));
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-rep-del".into(),
        team_id: Some("lin-team-rep".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: None,
        title: Some("Del".into()),
        description: None,
        updated_at: t0,
    });

    *store.fail_apply_steps_retryable_remaining.lock().unwrap() = 10;
    assert!(
        engine
            .push_stage_transition(&org, &team, &tkt_div.id, TicketStage::InReview)
            .await
            .is_err()
    );
    assert!(
        engine
            .push_stage_transition(&org, &team, &tkt_del.id, TicketStage::InReview)
            .await
            .is_err()
    );
    *store.fail_apply_steps_retryable_remaining.lock().unwrap() = 0;

    let pushed_ts = graphql.get_issue_sync("lin-rep-div").unwrap().updated_at;
    let t_div = pushed_ts + ChronoDuration::seconds(5);
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-rep-div".into(),
        team_id: Some("lin-team-rep".into()),
        project_id: None,
        state_id: Some("st-backlog".into()),
        state_name: Some("Backlog".into()),
        state_type: Some("backlog".into()),
        assignee_id: None,
        delegate_id: None,
        title: Some("Diverged in Linear".into()),
        description: None,
        updated_at: t_div,
    });
    graphql.remove_issue("lin-rep-del");

    engine.mark_degraded("disconnect while repairs armed");
    // Pass `since_override` well AFTER `t_div` so HTTP catch-up returns 0 events; both tickets
    // MUST still reconcile directly via `reconcile_pending_local_repairs`.
    let report = engine
        .reconcile_after_reconnect(Some(t_div + ChronoDuration::seconds(300)))
        .await
        .expect("reconcile succeeds");
    assert_eq!(report.catchup_events_fetched, 0);
    assert_eq!(report.inbound_applied, 1);
    assert_eq!(report.external_stops.len(), 2);
    assert!(report.external_stops.iter().any(|s| {
        s.ticket_id == tkt_div.id
            && matches!(
                s.reason,
                ExternalStopReason::StageMovedOutOfInProgress {
                    observed: TicketStage::Backlog,
                    ..
                }
            )
    }));
    assert!(report.external_stops.iter().any(|s| {
        s.ticket_id == tkt_del.id
            && matches!(s.reason, ExternalStopReason::RemoteIssueDeleted { .. })
    }));
    let persisted_div = mem_store.get_ticket_sync(&org, &tkt_div.id).unwrap();
    assert_eq!(persisted_div.workflow.stage(), TicketStage::Backlog);
    assert_eq!(persisted_div.title, "Diverged in Linear");
    assert!(mem_store.get_ticket_stop(&org, &tkt_div.id).is_some());
    assert!(mem_store.get_ticket_stop(&org, &tkt_del.id).is_some());
}

#[tokio::test]
async fn slim_hydration_preserves_fetched_timestamp_and_created_at_fallback_update_not_stale() {
    let graphql = Arc::new(InMemoryLinearGraphqlClient::default());
    graphql.set_team_states("lin-team-ts", standard_five_states());
    let store = Arc::new(InMemorySyncStore::default());
    let engine = LinearSyncEngine::new(
        LinearSyncConfig::default(),
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine");

    let org = OrgId::new("org_ts_hyd").unwrap();
    let team = TeamId::new("team_ts_hyd").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-ts", None)
        .await
        .expect("enroll");

    let tkt = make_ticket(
        &org,
        "tkt_ts_hyd",
        Some("lin-ts-hyd"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    store.insert_ticket(tkt.clone());

    let t0 = Utc::now() - ChronoDuration::seconds(60);
    let t1 = t0 + ChronoDuration::seconds(10);
    let t2 = t0 + ChronoDuration::seconds(20);
    let t3 = t0 + ChronoDuration::seconds(30);

    // Linear holds newer `InReview` state at `t3`.
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-ts-hyd".into(),
        team_id: Some("lin-team-ts".into()),
        project_id: None,
        state_id: Some("st-in-review".into()),
        state_name: Some("In Review".into()),
        state_type: Some("started".into()),
        assignee_id: None,
        delegate_id: None,
        title: Some("Hydrated T3".into()),
        description: None,
        updated_at: t3,
    });

    // 1. Slim event carries older `t1` and missing `issue`, so `get_issue` hydrates `t3`.
    let slim_t1 = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(ResourceKind::Issue, "lin-ts-hyd", t1),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-ts-hyd".into(),
        created_at: None,
        updated_at: t1,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into()],
        issue: None,
        comment: None,
        agent_session: None,
    };
    assert!(matches!(
        engine.handle_inbound_event(&slim_t1).await.unwrap(),
        InboundSyncOutcome::Applied {
            current_stage: TicketStage::InReview,
            ..
        }
    ));
    assert_eq!(engine.last_issue_watermark(), Some(t3));

    // 2. Delayed `t2` frame (`t1 < t2 < t3`) MUST be ignored as stale and MUST NOT rewind `InReview`.
    let delayed_t2 = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(ResourceKind::Issue, "lin-ts-hyd", t2),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-ts-hyd".into(),
        created_at: None,
        updated_at: t2,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-ts".into()),
            state_id: Some("st-ready".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    assert!(matches!(
        engine.handle_inbound_event(&delayed_t2).await.unwrap(),
        InboundSyncOutcome::IgnoredStaleEvent { .. }
    ));
    assert_eq!(
        store
            .get_ticket_sync(&org, &tkt.id)
            .unwrap()
            .workflow
            .stage(),
        TicketStage::InReview
    );

    // 3. `createdAt`-fallback `update` payload (`has_server_timestamp: true, has_updated_at: false`,
    //    `updated_at = t0 < t3`) MUST hydrate via `get_issue` when a prior applied timestamp exists:
    //    while Linear still holds `InReview` at `t3`, a delayed untimestamped snapshot claiming
    //    `st-ready` MUST NOT rewind `InReview`; once Linear genuinely moves to `Ready` at `t4 > t3`,
    //    the `createdAt`-fallback update hydrates `t4`, is NOT falsely dropped as stale, and applies.
    let created_at_fallback_update = NormalizedLinearEvent {
        dedupe_key: "created-at-fallback-update".into(),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-ts-hyd".into(),
        created_at: Some(t0),
        updated_at: t0,
        has_server_timestamp: true,
        has_updated_at: false,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec![
            "id".into(),
            "state".into(),
            "team".into(),
            "createdAt".into(),
        ],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-ts".into()),
            state_id: Some("st-ready".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    assert!(matches!(
        engine
            .handle_inbound_event(&created_at_fallback_update)
            .await
            .unwrap(),
        InboundSyncOutcome::Applied {
            current_stage: TicketStage::InReview,
            ..
        }
    ));
    assert_eq!(
        store
            .get_ticket_sync(&org, &tkt.id)
            .unwrap()
            .workflow
            .stage(),
        TicketStage::InReview
    );

    let t4 = t3 + ChronoDuration::seconds(10);
    graphql.upsert_issue(LinearIssueSnapshot {
        id: "lin-ts-hyd".into(),
        team_id: Some("lin-team-ts".into()),
        project_id: None,
        state_id: Some("st-ready".into()),
        state_name: Some("Ready".into()),
        state_type: Some("unstarted".into()),
        assignee_id: None,
        delegate_id: None,
        title: Some("Hydrated T4".into()),
        description: None,
        updated_at: t4,
    });
    assert!(matches!(
        engine
            .handle_inbound_event(&created_at_fallback_update)
            .await
            .unwrap(),
        InboundSyncOutcome::Applied {
            current_stage: TicketStage::Ready,
            ..
        }
    ));
    assert_eq!(engine.last_issue_watermark(), Some(t4));
    assert_eq!(
        store
            .get_ticket_sync(&org, &tkt.id)
            .unwrap()
            .workflow
            .stage(),
        TicketStage::Ready
    );
}

#[tokio::test]
async fn enroll_team_prevalidates_overrides_and_binding_before_creating_blocked_and_is_atomic() {
    let graphql = Arc::new(InMemoryLinearGraphqlClient::default());
    // 5 standard states (no `Blocked` state yet).
    graphql.set_team_states("lin-team-atomic", standard_five_states());
    let store = Arc::new(InMemorySyncStore::default());
    let engine = LinearSyncEngine::new(
        LinearSyncConfig::default(),
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine");

    let org = OrgId::new("org_enroll_atom").unwrap();
    let team_a = TeamId::new("team_enroll_a").unwrap();
    let team_b = TeamId::new("team_enroll_b").unwrap();

    // 1. Invalid override MUST fail BEFORE creating remote `Blocked` in Linear.
    let bad_overrides = dispatch_server::linear_sync::TeamMappingOverrides {
        stage_to_linear_state_id: HashMap::from([(TicketStage::Ready, "nonexistent-state".into())]),
    };
    let err_override = engine
        .enroll_team(
            org.clone(),
            team_a.clone(),
            "lin-team-atomic",
            Some(&bad_overrides),
        )
        .await
        .expect_err("invalid override must fail");
    assert!(matches!(
        err_override,
        LinearBidirectionalError::InvalidMappingOverride { .. }
    ));
    assert!(
        graphql.created_states().is_empty(),
        "must not create remote Blocked state when overrides fail validation"
    );

    // 2. Valid enrollment succeeds and creates `Blocked` once.
    let summary = engine
        .enroll_team(org.clone(), team_a.clone(), "lin-team-atomic", None)
        .await
        .expect("team_a enroll succeeds");
    assert!(summary.created_blocked_state);
    assert_eq!(graphql.created_states().len(), 1);

    // 3. Second team attempting to bind the same `linear_team_id` MUST fail with `Conflict`
    //    without creating another remote state or leaving orphaned mappings for `team_b`.
    graphql.set_team_states("lin-team-atomic", standard_five_states());
    let err_conflict = engine
        .enroll_team(org.clone(), team_b.clone(), "lin-team-atomic", None)
        .await
        .expect_err("duplicate linear_team_id must conflict");
    assert!(matches!(
        err_conflict,
        LinearBidirectionalError::Store(DbError::Conflict(_))
    ));
    assert_eq!(graphql.created_states().len(), 1);
    assert!(
        store
            .list_team_mappings(&org, &team_b)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn reconcile_pending_local_repairs_defers_watermark_until_catchup_succeeds() {
    struct FlakyCatchupGraphql {
        inner: InMemoryLinearGraphqlClient,
        fail_catchup_remaining: Mutex<usize>,
        recorded_since: Mutex<Vec<chrono::DateTime<Utc>>>,
    }

    #[async_trait::async_trait]
    impl LinearGraphqlClient for FlakyCatchupGraphql {
        async fn list_team_workflow_states(
            &self,
            linear_team_id: &str,
        ) -> Result<Vec<LinearWorkflowState>, LinearBidirectionalError> {
            self.inner.list_team_workflow_states(linear_team_id).await
        }

        async fn create_workflow_state(
            &self,
            input: CreateWorkflowStateInput,
        ) -> Result<LinearWorkflowState, LinearBidirectionalError> {
            self.inner.create_workflow_state(input).await
        }

        async fn update_issue(
            &self,
            input: UpdateLinearIssueInput,
        ) -> Result<LinearIssueUpdateResult, LinearBidirectionalError> {
            self.inner.update_issue(input).await
        }

        async fn get_issue(
            &self,
            linear_issue_id: &str,
        ) -> Result<Option<LinearIssueSnapshot>, LinearBidirectionalError> {
            self.inner.get_issue(linear_issue_id).await
        }

        async fn fetch_catchup_issues(
            &self,
            since: chrono::DateTime<Utc>,
            limit: usize,
            max_pages: usize,
        ) -> Result<Vec<NormalizedLinearEvent>, LinearBidirectionalError> {
            self.recorded_since.lock().unwrap().push(since);
            let should_fail = {
                let mut rem = self.fail_catchup_remaining.lock().unwrap();
                if *rem > 0 {
                    *rem -= 1;
                    true
                } else {
                    false
                }
            };
            if should_fail {
                return Err(LinearSyncError::HttpStatus {
                    status: 503,
                    body_snippet: "transient catchup failure".into(),
                }
                .into());
            }
            self.inner
                .fetch_catchup_issues(since, limit, max_pages)
                .await
        }
    }

    let graphql = Arc::new(FlakyCatchupGraphql {
        inner: InMemoryLinearGraphqlClient::default(),
        fail_catchup_remaining: Mutex::new(1),
        recorded_since: Mutex::new(Vec::new()),
    });
    graphql
        .inner
        .set_team_states("lin-team-wm", standard_five_states());
    let mem_store = Arc::new(InMemorySyncStore::default());
    let store = Arc::new(FaultySyncStore::new(Arc::clone(&mem_store)));
    let engine = LinearSyncEngine::new(
        LinearSyncConfig {
            catchup_overlap: Duration::from_secs(0),
            ..LinearSyncConfig::default()
        },
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine");

    let org = OrgId::new("org_rep_wm").unwrap();
    let team = TeamId::new("team_rep_wm").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-wm", None)
        .await
        .expect("enroll");

    let t0 = Utc::now() - ChronoDuration::seconds(120);
    let t_later = t0 + ChronoDuration::seconds(90);

    // Seed Ticket A and Ticket B; establish pre-outage watermark at `t0`.
    let tkt_a = make_ticket(
        &org,
        "tkt_wm_a",
        Some("lin-wm-a"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    let tkt_b = make_ticket(
        &org,
        "tkt_wm_b",
        Some("lin-wm-b"),
        TicketStage::Ready,
        TicketKind::Code,
    );
    mem_store.insert_ticket(tkt_a.clone());
    mem_store.insert_ticket(tkt_b.clone());
    graphql.inner.upsert_issue(LinearIssueSnapshot {
        id: "lin-wm-a".into(),
        team_id: Some("lin-team-wm".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: None,
        title: Some("Ticket A".into()),
        description: None,
        updated_at: t0,
    });
    graphql.inner.upsert_issue(LinearIssueSnapshot {
        id: "lin-wm-b".into(),
        team_id: Some("lin-team-wm".into()),
        project_id: None,
        state_id: Some("st-ready".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: None,
        title: Some("Ticket B".into()),
        description: None,
        updated_at: t0,
    });

    // Establish initial persisted watermark `t0` via an inbound event.
    let seed_evt = NormalizedLinearEvent {
        dedupe_key: "seed-wm-t0".into(),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-wm-b".into(),
        created_at: None,
        updated_at: t0,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: t0,
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-wm".into()),
            state_id: Some("st-ready".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    engine.handle_inbound_event(&seed_evt).await.unwrap();
    assert_eq!(engine.last_issue_watermark(), Some(t0));
    assert_eq!(mem_store.load_issue_watermark().await.unwrap(), Some(t0));

    // Arm a `PendingLocalRepair` on Ticket A by failing the local DB write after GraphQL succeeds,
    // without advancing the issue watermark (we keep `t0` as the persisted pre-outage watermark).
    *store.fail_apply_steps_retryable_remaining.lock().unwrap() = 5;
    assert!(
        engine
            .push_stage_transition(&org, &team, &tkt_a.id, TicketStage::InReview)
            .await
            .is_err()
    );
    *store.fail_apply_steps_retryable_remaining.lock().unwrap() = 0;

    // Reset watermark back to `t0` to model pre-outage watermark before the diverged repair.
    let t_repair = Utc::now() + ChronoDuration::seconds(60);
    let t_outage_b = Utc::now() + ChronoDuration::seconds(20);
    let pre_outage_wm = engine.last_issue_watermark().unwrap();
    assert!(pre_outage_wm < t_outage_b && t_outage_b < t_repair);

    // During outage: Ticket B moves to `Backlog` at `t_outage_b`, and Ticket A diverges to `Backlog`
    // at `t_repair > t_outage_b`.
    graphql.inner.upsert_issue(LinearIssueSnapshot {
        id: "lin-wm-b".into(),
        team_id: Some("lin-team-wm".into()),
        project_id: None,
        state_id: Some("st-backlog".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: None,
        title: Some("Ticket B".into()),
        description: None,
        updated_at: t_outage_b,
    });
    graphql.inner.upsert_issue(LinearIssueSnapshot {
        id: "lin-wm-a".into(),
        team_id: Some("lin-team-wm".into()),
        project_id: None,
        state_id: Some("st-backlog".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: None,
        title: Some("Ticket A".into()),
        description: None,
        updated_at: t_repair,
    });

    engine.mark_degraded("outage before catchup failure");
    // 1. First reconnect: Ticket A repair applies immediately, then `fetch_catchup_issues` fails
    //    transiently. Watermark in BOTH memory and store MUST remain `pre_outage_wm` (not `t_repair`).
    let err = engine
        .reconcile_after_reconnect(None)
        .await
        .expect_err("transient catchup error must abort reconcile");
    assert!(err.is_transient_transport_error());
    assert_eq!(
        mem_store
            .get_ticket_sync(&org, &tkt_a.id)
            .unwrap()
            .workflow
            .stage(),
        TicketStage::Backlog,
        "diverged Ticket A repair must still apply immediately"
    );
    assert_eq!(
        engine.last_issue_watermark(),
        Some(pre_outage_wm),
        "in-memory watermark must NOT jump to t_repair before catch-up succeeds"
    );
    assert_eq!(
        mem_store.load_issue_watermark().await.unwrap(),
        Some(pre_outage_wm),
        "persisted watermark must NOT jump to t_repair before catch-up succeeds"
    );

    // Per-issue `last_applied_updated_at` for Ticket A DID advance immediately to `t_repair`, so a
    // delayed pre-divergence event for Ticket A is ignored as stale.
    let stale_a = NormalizedLinearEvent {
        dedupe_key: "stale-a-before-repair".into(),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-wm-a".into(),
        created_at: None,
        updated_at: t_repair - ChronoDuration::seconds(5),
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-wm".into()),
            state_id: Some("st-in-review".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    assert!(matches!(
        engine.handle_inbound_event(&stale_a).await.unwrap(),
        InboundSyncOutcome::IgnoredStaleEvent { .. }
    ));

    // 2. Second reconnect succeeds: `catchup_since` starts from `pre_outage_wm` (NOT `t_repair`),
    //    so Ticket B's earlier outage edit at `t_outage_b` is NOT skipped!
    let report = engine
        .reconcile_after_reconnect(None)
        .await
        .expect("second reconnect succeeds");
    assert_eq!(
        graphql.recorded_since.lock().unwrap().as_slice(),
        &[pre_outage_wm, pre_outage_wm]
    );
    assert_eq!(
        mem_store
            .get_ticket_sync(&org, &tkt_b.id)
            .unwrap()
            .workflow
            .stage(),
        TicketStage::Backlog,
        "Ticket B outage edit at t_outage_b must be applied during retry catch-up"
    );
    assert!(report.catchup_events_fetched >= 1);

    // 3. Clean reconnect with a diverged repair commits the deferred repair watermark AFTER
    //    `fetch_catchup_issues` and the catch-up loop succeed (even when catch-up returns 0 events).
    let tkt_c = make_ticket(
        &org,
        "tkt_wm_c",
        Some("lin-wm-c"),
        TicketStage::InProgress,
        TicketKind::Code,
    );
    mem_store.insert_ticket(tkt_c.clone());
    graphql.inner.upsert_issue(LinearIssueSnapshot {
        id: "lin-wm-c".into(),
        team_id: Some("lin-team-wm".into()),
        project_id: None,
        state_id: Some("st-in-progress".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: None,
        title: Some("Ticket C".into()),
        description: None,
        updated_at: t_later,
    });
    *store.fail_apply_steps_retryable_remaining.lock().unwrap() = 5;
    assert!(
        engine
            .push_stage_transition(&org, &team, &tkt_c.id, TicketStage::InReview)
            .await
            .is_err()
    );
    *store.fail_apply_steps_retryable_remaining.lock().unwrap() = 0;

    let t_c_div = t_repair + ChronoDuration::seconds(30);
    graphql.inner.upsert_issue(LinearIssueSnapshot {
        id: "lin-wm-c".into(),
        team_id: Some("lin-team-wm".into()),
        project_id: None,
        state_id: Some("st-backlog".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: None,
        title: Some("Ticket C".into()),
        description: None,
        updated_at: t_c_div,
    });
    engine.mark_degraded("clean reconnect commits deferred repair watermark");
    let clean_report = engine
        .reconcile_after_reconnect(Some(t_c_div + ChronoDuration::seconds(5)))
        .await
        .expect("clean reconcile succeeds");
    assert_eq!(clean_report.catchup_events_fetched, 0);
    assert_eq!(engine.last_issue_watermark(), Some(t_c_div));
    assert_eq!(
        mem_store.load_issue_watermark().await.unwrap(),
        Some(t_c_div)
    );
}

#[tokio::test]
async fn live_non_stage_outage_guard_allows_move_back_to_expected_prior_when_local_stage_superseded()
 {
    let graphql = Arc::new(InMemoryLinearGraphqlClient::default());
    graphql.set_team_states("lin-team-sup", standard_five_states());
    let store = Arc::new(InMemorySyncStore::default());
    let engine = LinearSyncEngine::new(
        LinearSyncConfig::default(),
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine");

    let org = OrgId::new("org_sup_guard").unwrap();
    let team = TeamId::new("team_sup_guard").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-sup", None)
        .await
        .expect("enroll");

    let tkt = make_ticket(
        &org,
        "tkt_sup_guard",
        Some("lin-sup-guard"),
        TicketStage::Ready,
        TicketKind::Code,
    );
    store.insert_ticket(tkt.clone());

    // During outage, Dispatch buffers `Ready -> InProgress` (`expected_prior_stage = Ready`,
    // `target_stage = InProgress`).
    engine.mark_degraded("outage");
    engine
        .push_stage_transition(&org, &team, &tkt.id, TicketStage::InProgress)
        .await
        .expect("buffered Ready -> InProgress");
    assert_eq!(
        store
            .get_ticket_sync(&org, &tkt.id)
            .unwrap()
            .workflow
            .stage(),
        TicketStage::InProgress
    );

    let t1 = Utc::now();
    // Before reconnect, a live external move transitions the ticket to `Backlog` so local
    // `current_stage` (`Backlog`) is no longer `m.target_stage` (`InProgress`).
    let move_to_backlog = NormalizedLinearEvent {
        dedupe_key: "sup-move-backlog".into(),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-sup-guard".into(),
        created_at: None,
        updated_at: t1,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: t1,
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-sup".into()),
            state_id: Some("st-backlog".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    assert!(matches!(
        engine.handle_inbound_event(&move_to_backlog).await.unwrap(),
        InboundSyncOutcome::Applied {
            previous_stage: TicketStage::InProgress,
            current_stage: TicketStage::Backlog,
            ..
        }
    ));

    // Now Linear moves the issue back to `Ready` (`observed_stage == m.expected_prior_stage`):
    // because `current_stage` (`Backlog`) != `m.target_stage` (`InProgress`), the non-stage outage
    // guard MUST NOT block the move back to `Ready`!
    let t2 = t1 + ChronoDuration::seconds(5);
    let move_back_to_ready = NormalizedLinearEvent {
        dedupe_key: "sup-move-ready".into(),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-sup-guard".into(),
        created_at: None,
        updated_at: t2,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: t2,
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-sup".into()),
            state_id: Some("st-ready".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    assert!(matches!(
        engine
            .handle_inbound_event(&move_back_to_ready)
            .await
            .unwrap(),
        InboundSyncOutcome::Applied {
            previous_stage: TicketStage::Backlog,
            current_stage: TicketStage::Ready,
            ..
        }
    ));
    assert_eq!(
        store
            .get_ticket_sync(&org, &tkt.id)
            .unwrap()
            .workflow
            .stage(),
        TicketStage::Ready
    );
}

#[tokio::test]
async fn action_variants_deleted_removed_and_created_are_handled_consistently() {
    let graphql = Arc::new(InMemoryLinearGraphqlClient::default());
    graphql.set_team_states("lin-team-act", standard_five_states());
    let store = Arc::new(InMemorySyncStore::default());
    let engine = LinearSyncEngine::new(
        LinearSyncConfig::default(),
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine");

    let org = OrgId::new("org_act_var").unwrap();
    let team = TeamId::new("team_act_var").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-act", None)
        .await
        .expect("enroll");

    // 1. `"created"` action with `has_server_timestamp: true, has_updated_at: false` treats
    //    `createdAt` as authoritative and advances `last_issue_watermark`.
    let t_create = Utc::now() - ChronoDuration::seconds(30);
    let tkt_created = make_ticket(
        &org,
        "tkt_act_created",
        Some("lin-act-created"),
        TicketStage::Backlog,
        TicketKind::Code,
    );
    store.insert_ticket(tkt_created.clone());
    let created_evt = NormalizedLinearEvent {
        dedupe_key: "act-created-1".into(),
        resource: ResourceKind::Issue,
        action: " Created ".into(),
        entity_id: "lin-act-created".into(),
        created_at: Some(t_create),
        updated_at: t_create,
        has_server_timestamp: true,
        has_updated_at: false,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-act".into()),
            state_id: Some("st-ready".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    assert!(matches!(
        engine.handle_inbound_event(&created_evt).await.unwrap(),
        InboundSyncOutcome::Applied {
            current_stage: TicketStage::Ready,
            ..
        }
    ));
    assert_eq!(engine.last_issue_watermark(), Some(t_create));

    // 2. `"deleted"` and `"removed"` action variants trigger `RemoteIssueDeleted` and stop runs.
    for (idx, action) in ["deleted", " REMOVED "].into_iter().enumerate() {
        let tkt_id = format!("tkt_act_del_{idx}");
        let issue_id = format!("lin-act-del-{idx}");
        let exec_id = format!("exec_act_del_{idx}");
        let tkt = make_ticket(
            &org,
            &tkt_id,
            Some(&issue_id),
            TicketStage::InProgress,
            TicketKind::Code,
        );
        store.insert_ticket(tkt.clone());
        store.insert_execution(make_running_execution(&org, &exec_id, &tkt_id));

        let ts = t_create + ChronoDuration::seconds((idx as i64 + 1) * 5);
        let del_evt = NormalizedLinearEvent {
            dedupe_key: format!("act-del-{idx}"),
            resource: ResourceKind::Issue,
            action: action.into(),
            entity_id: issue_id.clone(),
            created_at: None,
            updated_at: ts,
            has_server_timestamp: true,
            has_updated_at: true,
            observed_at: ts,
            source: EventSource::Subscription,
            field_shape: vec!["id".into()],
            issue: None,
            comment: None,
            agent_session: None,
        };
        assert!(matches!(
            engine.handle_inbound_event(&del_evt).await.unwrap(),
            InboundSyncOutcome::RemoteIssueDeleted {
                external_stop: Some(ref stop),
                ..
            } if matches!(stop.reason, ExternalStopReason::RemoteIssueDeleted { .. })
        ));
        assert!(store.get_ticket_stop(&org, &tkt.id).is_some());
    }
}

#[tokio::test]
async fn untimestamped_full_snapshot_update_hydrates_when_prior_timestamp_or_echo_exists() {
    struct CountingGetIssueGraphql {
        inner: InMemoryLinearGraphqlClient,
        get_issue_calls: Mutex<usize>,
    }

    #[async_trait::async_trait]
    impl LinearGraphqlClient for CountingGetIssueGraphql {
        async fn list_team_workflow_states(
            &self,
            linear_team_id: &str,
        ) -> Result<Vec<LinearWorkflowState>, LinearBidirectionalError> {
            self.inner.list_team_workflow_states(linear_team_id).await
        }

        async fn create_workflow_state(
            &self,
            input: CreateWorkflowStateInput,
        ) -> Result<LinearWorkflowState, LinearBidirectionalError> {
            self.inner.create_workflow_state(input).await
        }

        async fn update_issue(
            &self,
            input: UpdateLinearIssueInput,
        ) -> Result<LinearIssueUpdateResult, LinearBidirectionalError> {
            self.inner.update_issue(input).await
        }

        async fn get_issue(
            &self,
            linear_issue_id: &str,
        ) -> Result<Option<LinearIssueSnapshot>, LinearBidirectionalError> {
            *self.get_issue_calls.lock().unwrap() += 1;
            self.inner.get_issue(linear_issue_id).await
        }

        async fn fetch_catchup_issues(
            &self,
            since: chrono::DateTime<Utc>,
            limit: usize,
            max_pages: usize,
        ) -> Result<Vec<NormalizedLinearEvent>, LinearBidirectionalError> {
            self.inner
                .fetch_catchup_issues(since, limit, max_pages)
                .await
        }
    }

    let graphql = Arc::new(CountingGetIssueGraphql {
        inner: InMemoryLinearGraphqlClient::default(),
        get_issue_calls: Mutex::new(0),
    });
    graphql
        .inner
        .set_team_states("lin-team-unthyd", standard_five_states());
    let store = Arc::new(InMemorySyncStore::default());
    let engine = LinearSyncEngine::new(
        LinearSyncConfig::default(),
        Arc::clone(&graphql),
        Arc::clone(&store),
    )
    .expect("engine");

    let org = OrgId::new("org_unthyd").unwrap();
    let team = TeamId::new("team_unthyd").unwrap();
    engine
        .enroll_team(org.clone(), team.clone(), "lin-team-unthyd", None)
        .await
        .expect("enroll");

    let tkt = make_ticket(
        &org,
        "tkt_unthyd",
        Some("lin-unthyd-1"),
        TicketStage::Ready,
        TicketKind::Code,
    );
    store.insert_ticket(tkt.clone());
    graphql.inner.upsert_issue(LinearIssueSnapshot {
        id: "lin-unthyd-1".into(),
        team_id: Some("lin-team-unthyd".into()),
        project_id: None,
        state_id: Some("st-ready".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: None,
        title: Some("Untimestamped Hyd".into()),
        description: None,
        updated_at: Utc::now() - ChronoDuration::seconds(30),
    });

    // Outbound push `Ready -> InProgress` confirms echo marker and advances `last_applied_updated_at`.
    let pushed = engine
        .push_stage_transition(&org, &team, &tkt.id, TicketStage::InProgress)
        .await
        .expect("push InProgress");
    let t_pushed = match pushed {
        OutboundSyncOutcome::Pushed { updated_at, .. } => updated_at.expect("pushed updated_at"),
        other => panic!("expected Pushed, got {other:?}"),
    };
    store.insert_execution(make_running_execution(&org, "exec_unthyd", "tkt_unthyd"));
    assert_eq!(*graphql.get_issue_calls.lock().unwrap(), 0);

    // Delayed untimestamped full-snapshot `update` claiming stale `st-ready` MUST hydrate via
    // `graphql.get_issue`, observe authoritative `st-in-progress` at `t_pushed`, suppress as echo,
    // and NEVER rewind state or fire a false `Stop Ticket`.
    let delayed_untimestamped = NormalizedLinearEvent {
        dedupe_key: "unthyd-delayed-ready".into(),
        resource: ResourceKind::Issue,
        action: "update".into(),
        entity_id: "lin-unthyd-1".into(),
        created_at: None,
        updated_at: Utc::now(),
        has_server_timestamp: false,
        has_updated_at: false,
        observed_at: Utc::now(),
        source: EventSource::Subscription,
        field_shape: vec!["id".into(), "state".into(), "team".into()],
        issue: Some(LinearIssueEventSnapshot {
            team_id: Some("lin-team-unthyd".into()),
            state_id: Some("st-ready".into()),
            ..Default::default()
        }),
        comment: None,
        agent_session: None,
    };
    assert!(matches!(
        engine
            .handle_inbound_event(&delayed_untimestamped)
            .await
            .unwrap(),
        InboundSyncOutcome::SuppressedEcho {
            stage: TicketStage::InProgress,
            ..
        }
    ));
    assert_eq!(*graphql.get_issue_calls.lock().unwrap(), 1);
    assert_eq!(
        store
            .get_ticket_sync(&org, &tkt.id)
            .unwrap()
            .workflow
            .stage(),
        TicketStage::InProgress
    );
    assert!(store.get_ticket_stop(&org, &tkt.id).is_none());

    // Once Linear genuinely moves to `st-ready` at `t_newer > t_pushed`, an untimestamped update
    // hydrates the authoritative `st-ready` snapshot, applies `Ready`, and triggers `Stop Ticket`.
    let t_newer = t_pushed + ChronoDuration::seconds(10);
    graphql.inner.upsert_issue(LinearIssueSnapshot {
        id: "lin-unthyd-1".into(),
        team_id: Some("lin-team-unthyd".into()),
        project_id: None,
        state_id: Some("st-ready".into()),
        state_name: None,
        state_type: None,
        assignee_id: None,
        delegate_id: None,
        title: Some("Untimestamped Hyd".into()),
        description: None,
        updated_at: t_newer,
    });
    assert!(matches!(
        engine
            .handle_inbound_event(&delayed_untimestamped)
            .await
            .unwrap(),
        InboundSyncOutcome::Applied {
            current_stage: TicketStage::Ready,
            external_stop: Some(ref stop),
            ..
        } if matches!(stop.reason, ExternalStopReason::StageMovedOutOfInProgress { .. })
    ));
    assert_eq!(*graphql.get_issue_calls.lock().unwrap(), 2);
    assert_eq!(engine.last_issue_watermark(), Some(t_newer));
    assert!(store.get_ticket_stop(&org, &tkt.id).is_some());
}
