use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use dispatch_server::linear_subscriptions::{
    AgentSessionLatencyMeasurement, BackoffPolicy, CatchUpProbeResult, ClientMessage, EventSource,
    GRAPHQL_TRANSPORT_WS_PROTOCOL, IntrospectedField, LinearAuth, LinearHttpClient,
    LinearSubscriptionClient, LinearSubscriptionConfig, LinearSyncError, ResourceKind,
    ResourceWatermarks, SchemaIntrospectionReport, ServerMessage, SessionCommand,
    SubscriptionOperation, WebSocketProbeResult, build_agent_subscription_probe_operations,
    evaluate_agent_session_gate, evaluate_private_subscription_gate,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, Notify, mpsc};
use tokio_tungstenite::accept_hdr_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{
    ErrorResponse, Request as WsRequest, Response as WsResponse,
};
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

type RecordedSinceLog = Arc<Mutex<Vec<(String, String)>>>;
type RetryCatchupState = (Arc<AtomicUsize>, Arc<Mutex<Vec<String>>>);
type DateHeaderSweepState = (Arc<AtomicUsize>, Arc<Mutex<Vec<DateTime<Utc>>>>);

const TEST_API_KEY: &str = "lin_api_offline_integration_secret_98765";

fn parse_rfc3339(ts: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(ts)
        .expect("valid rfc3339")
        .with_timezone(&Utc)
}

async fn spawn_http_mock(router: Router) -> String {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ephemeral http port");
    let addr = listener.local_addr().expect("local http addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, router).await;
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

        let proto = req
            .headers()
            .get("sec-websocket-protocol")
            .and_then(|v| v.to_str().ok());
        assert_eq!(proto, Some(GRAPHQL_TRANSPORT_WS_PROTOCOL));

        resp.headers_mut().insert(
            "sec-websocket-protocol",
            GRAPHQL_TRANSPORT_WS_PROTOCOL.parse().expect("header value"),
        );
        Ok(resp)
    }
}

#[tokio::test]
async fn graphql_transport_ws_probe_verifies_handshake_subprotocol_and_keepalive() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ws mock");
    let addr = listener.local_addr().expect("ws addr");

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept client");
        let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
            .await
            .expect("upgrade ws");

        let init = ws
            .next()
            .await
            .expect("init frame")
            .expect("valid init frame");
        let init_json: Value =
            serde_json::from_str(init.to_text().expect("text frame")).expect("parse init");
        assert_eq!(init_json["type"], "connection_init");
        assert_eq!(init_json["payload"]["Authorization"], TEST_API_KEY);

        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                .unwrap()
                .into(),
        ))
        .await
        .expect("send ack");

        let ping = ws
            .next()
            .await
            .expect("ping frame")
            .expect("valid ping frame");
        let ping_json: Value =
            serde_json::from_str(ping.to_text().expect("text frame")).expect("parse ping");
        assert_eq!(ping_json["type"], "ping");

        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::Pong {
                payload: ping_json.get("payload").cloned(),
            })
            .unwrap()
            .into(),
        ))
        .await
        .expect("send pong");
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.ws_url = format!("ws://{addr}/graphql");
    cfg.http_url = "http://127.0.0.1:1/graphql".to_string();

    let client = LinearSubscriptionClient::new(cfg).expect("client");
    let probe = client.probe_websocket_endpoint().await;
    server.await.expect("mock server completed");

    assert!(probe.upgrade_succeeded);
    assert_eq!(probe.http_status, Some(101));
    assert_eq!(
        probe.negotiated_subprotocol.as_deref(),
        Some(GRAPHQL_TRANSPORT_WS_PROTOCOL)
    );
    assert!(probe.connection_ack_received);
    assert!(probe.keepalive_pong_received);
    assert!(probe.error.is_none());

    let serialized = serde_json::to_string(&probe).expect("serialize probe");
    assert!(!serialized.contains(TEST_API_KEY));
}

#[tokio::test]
async fn graphql_transport_ws_probe_reports_http_rejection_and_redacts_secret() {
    let router = Router::new().route(
        "/graphql",
        get(|| async {
            (
                StatusCode::BAD_REQUEST,
                format!("WebSocket upgrade unsupported; received token {TEST_API_KEY}"),
            )
        }),
    );
    let base = spawn_http_mock(router).await;
    let ws_url = format!("{}/graphql", base.replacen("http://", "ws://", 1));

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.ws_url = ws_url;
    cfg.http_url = format!("{base}/graphql");

    let client = LinearSubscriptionClient::new(cfg).expect("client");
    let probe = client.probe_websocket_endpoint().await;

    assert!(!probe.upgrade_succeeded);
    assert_eq!(probe.http_status, Some(400));
    assert!(!probe.connection_ack_received);
    assert!(!probe.keepalive_pong_received);
    let snippet = probe.response_body_snippet.expect("body snippet");
    assert!(!snippet.contains(TEST_API_KEY));
    assert!(snippet.contains("[REDACTED]"));
}

#[tokio::test]
async fn schema_introspection_distinguishes_object_type_from_root_subscription_type() {
    let router = Router::new().route(
        "/graphql",
        post(|headers: HeaderMap, Json(body): Json<Value>| async move {
            let auth = headers
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .unwrap_or_default();
            assert_eq!(auth, TEST_API_KEY);
            let query = body
                .get("query")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if query.contains("DispatchRootTypesProbe") {
                Json(json!({
                    "data": {
                        "viewer": { "id": "usr-redacted" },
                        "__schema": {
                            "queryType": { "name": "Query" },
                            "mutationType": { "name": "Mutation" },
                            "subscriptionType": null
                        }
                    }
                }))
            } else {
                Json(json!({
                    "data": {
                        "__type": {
                            "kind": "OBJECT",
                            "name": "Subscription",
                            "fields": [
                                { "name": "id" },
                                { "name": "seats" }
                            ]
                        }
                    }
                }))
            }
        }),
    );
    let base = spawn_http_mock(router).await;

    let http = LinearHttpClient::new(
        format!("{base}/graphql"),
        LinearAuth::personal_api_key(TEST_API_KEY),
        Duration::from_secs(5),
    )
    .expect("http client");

    let report = http.introspect_schema().await.expect("introspect");
    assert_eq!(report.http_status, 200);
    assert!(report.viewer_authenticated);
    assert_eq!(report.query_type_name.as_deref(), Some("Query"));
    assert_eq!(report.mutation_type_name.as_deref(), Some("Mutation"));
    assert_eq!(report.subscription_type_name, None);
    assert!(report.subscription_fields.is_empty());
    assert_eq!(
        report.subscription_object_type_kind.as_deref(),
        Some("OBJECT")
    );
    assert_eq!(report.subscription_object_field_names, vec!["id", "seats"]);
}

#[tokio::test]
async fn reconnect_dedupe_keepalive_and_gap_recovery_across_simulated_disconnect() {
    let t1 = "2026-06-01T10:00:00Z";
    let t1b = "2026-06-01T10:00:10Z";
    let t2 = "2026-06-01T10:01:00Z";
    let t3 = "2026-06-01T10:02:00Z";

    // Mock HTTP catch-up endpoint returning both the boundary event (t1b, already seen over WS)
    // and the missed comment event (t2, created while disconnected).
    let captured_since = Arc::new(Mutex::new(Vec::<(String, String)>::new()));
    let captured_since_clone = Arc::clone(&captured_since);

    let http_router = Router::new()
        .route(
            "/graphql",
            post(
                |State(seen_since): State<RecordedSinceLog>,
                 headers: HeaderMap,
                 Json(body): Json<Value>| async move {
                    assert_eq!(
                        headers.get("authorization").and_then(|v| v.to_str().ok()),
                        Some(TEST_API_KEY)
                    );
                    let query = body
                        .get("query")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let since = body
                        .pointer("/variables/since")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string();

                    if query.contains("DispatchCatchUpIssues") {
                        seen_since.lock().await.push(("issues".into(), since));
                        Json(json!({
                            "data": {
                                "issues": {
                                    "pageInfo": { "hasNextPage": false, "endCursor": null },
                                    "nodes": [
                                        {
                                            "id": "iss-1",
                                            "createdAt": "2026-06-01T09:55:00Z",
                                            "updatedAt": "2026-06-01T10:00:10Z",
                                            "state": { "name": "In Progress", "type": "started" },
                                            "assignee": { "id": "usr-1" },
                                            "project": { "id": "prj-1" }
                                        }
                                    ]
                                }
                            }
                        }))
                    } else if query.contains("DispatchCatchUpComments") {
                        seen_since.lock().await.push(("comments".into(), since));
                        Json(json!({
                            "data": {
                                "comments": {
                                    "pageInfo": { "hasNextPage": false, "endCursor": null },
                                    "nodes": [
                                        {
                                            "id": "cmt-2",
                                            "createdAt": "2026-06-01T10:01:00Z",
                                            "updatedAt": "2026-06-01T10:01:00Z",
                                            "issue": { "id": "iss-1" }
                                        }
                                    ]
                                }
                            }
                        }))
                    } else {
                        seen_since.lock().await.push(("projects".into(), since));
                        Json(json!({
                            "data": {
                                "projects": {
                                    "pageInfo": { "hasNextPage": false, "endCursor": null },
                                    "nodes": []
                                }
                            }
                        }))
                    }
                },
            ),
        )
        .with_state(captured_since_clone);
    let http_base = spawn_http_mock(http_router).await;

    // Mock WS server accepting two sequential connections.
    let ws_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ws listener");
    let ws_addr = ws_listener.local_addr().expect("ws addr");
    let conn_count = Arc::new(AtomicUsize::new(0));
    let conn_count_server = Arc::clone(&conn_count);

    let ws_server = tokio::spawn(async move {
        for expected_conn in 1..=2 {
            let (stream, _) = ws_listener.accept().await.expect("accept ws");
            let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
                .await
                .expect("upgrade ws");
            let current = conn_count_server.fetch_add(1, Ordering::SeqCst) + 1;
            assert_eq!(current, expected_conn);

            // Handshake
            let init = ws.next().await.expect("init").expect("init frame");
            let init_val: Value = serde_json::from_str(init.to_text().unwrap()).unwrap();
            assert_eq!(init_val["type"], "connection_init");

            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();

            // Subscribe
            let sub = ws.next().await.expect("subscribe").expect("sub frame");
            let sub_val: Value = serde_json::from_str(sub.to_text().unwrap()).unwrap();
            assert_eq!(sub_val["type"], "subscribe");
            assert_eq!(sub_val["id"], "sub-1");

            if expected_conn == 1 {
                // Server keepalive ping -> verify client replies pong.
                ws.send(Message::Text(
                    serde_json::to_string(&ServerMessage::Ping {
                        payload: Some(json!({"seq": 1})),
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();

                let pong = ws.next().await.expect("pong").expect("pong frame");
                let pong_val: Value = serde_json::from_str(pong.to_text().unwrap()).unwrap();
                assert_eq!(pong_val["type"], "pong");
                assert_eq!(pong_val["payload"]["seq"], 1);

                // Send Event A twice (live duplicate), followed by Event A2 so the test can
                // observe A2 and know deterministically that the duplicate frame was processed.
                let event_a = ServerMessage::Next {
                    id: "sub-1".into(),
                    payload: json!({
                        "data": {
                            "issueUpdated": {
                                "action": "update",
                                "type": "Issue",
                                "data": {
                                    "id": "iss-1",
                                    "updatedAt": t1,
                                    "state": { "name": "In Progress" },
                                    "assignee": { "id": "usr-1" }
                                }
                            }
                        }
                    }),
                };
                let encoded = serde_json::to_string(&event_a).unwrap();
                ws.send(Message::Text(encoded.clone().into()))
                    .await
                    .unwrap();
                ws.send(Message::Text(encoded.into())).await.unwrap();

                let event_a2 = ServerMessage::Next {
                    id: "sub-1".into(),
                    payload: json!({
                        "data": {
                            "issueUpdated": {
                                "action": "update",
                                "type": "Issue",
                                "data": {
                                    "id": "iss-1",
                                    "updatedAt": t1b,
                                    "state": { "name": "In Progress" },
                                    "assignee": { "id": "usr-1" }
                                }
                            }
                        }
                    }),
                };
                ws.send(Message::Text(
                    serde_json::to_string(&event_a2).unwrap().into(),
                ))
                .await
                .unwrap();

                // Wait until client closes during simulated disconnect.
                while let Some(Ok(msg)) = ws.next().await {
                    if matches!(msg, Message::Close(_)) {
                        break;
                    }
                }
            } else {
                // Connection #2: send Event C (project status update at t3).
                let event_c = ServerMessage::Next {
                    id: "sub-1".into(),
                    payload: json!({
                        "data": {
                            "projectUpdated": {
                                "action": "update",
                                "type": "Project",
                                "data": {
                                    "id": "prj-3",
                                    "updatedAt": t3,
                                    "state": "started"
                                }
                            }
                        }
                    }),
                };
                ws.send(Message::Text(
                    serde_json::to_string(&event_c).unwrap().into(),
                ))
                .await
                .unwrap();

                // Drain until client sends complete/close on shutdown.
                while let Some(Ok(msg)) = ws.next().await {
                    if matches!(msg, Message::Close(_)) {
                        break;
                    }
                }
            }
        }
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.http_url = format!("{http_base}/graphql");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.backoff = BackoffPolicy {
        initial: Duration::from_millis(20),
        max: Duration::from_millis(80),
        multiplier: 2.0,
        jitter_ratio: 0.1,
    };
    cfg.keepalive_interval = Duration::from_secs(30);
    cfg.catchup_overlap = Duration::ZERO;

    let http_client = LinearHttpClient::new(
        cfg.http_url.clone(),
        cfg.auth.clone(),
        Duration::from_secs(5),
    )
    .expect("http client");
    let ws_client = LinearSubscriptionClient::new(cfg).expect("ws client");

    let (event_tx, mut event_rx) = mpsc::channel(32);
    let (cmd_tx, cmd_rx) = mpsc::channel(8);

    let runner = tokio::spawn(async move {
        ws_client
            .run_with_reconnect(
                vec![SubscriptionOperation::new(
                    "sub-1",
                    "subscription { issueUpdated { id updatedAt } }",
                )],
                event_tx,
                cmd_rx,
                None,
                Some(http_client),
                Some(3),
            )
            .await
            .expect("session loop")
    });

    // 1. Expect Event A and Event A2 from initial live subscription (duplicate of A suppressed).
    let first = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("recv first")
        .expect("event A");
    assert_eq!(first.resource, ResourceKind::Issue);
    assert_eq!(first.entity_id, "iss-1");
    assert_eq!(first.source, EventSource::Subscription);
    assert_eq!(first.updated_at, parse_rfc3339(t1));

    let first_b = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("recv first_b")
        .expect("event A2");
    assert_eq!(first_b.resource, ResourceKind::Issue);
    assert_eq!(first_b.entity_id, "iss-1");
    assert_eq!(first_b.source, EventSource::Subscription);
    assert_eq!(first_b.updated_at, parse_rfc3339(t1b));

    // 2. Simulate disconnect so client reconnects and runs catch-up query from t1b.
    cmd_tx
        .send(SessionCommand::SimulateDisconnect)
        .await
        .expect("send disconnect");

    // 3. Collect the next two unique events (missed Comment B via catch-up + Project C via resubscription).
    let second = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("recv second")
        .expect("event B");
    let third = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("recv third")
        .expect("event C");

    // Shutdown cleanly.
    cmd_tx
        .send(SessionCommand::Shutdown)
        .await
        .expect("send shutdown");

    let metrics = runner.await.expect("runner finished");
    ws_server.await.expect("mock ws server finished");

    let mut received = [second, third];
    received.sort_by_key(|e| e.updated_at);

    assert_eq!(received[0].resource, ResourceKind::Comment);
    assert_eq!(received[0].entity_id, "cmt-2");
    assert_eq!(received[0].source, EventSource::CatchUpQuery);
    assert_eq!(received[0].updated_at, parse_rfc3339(t2));

    assert_eq!(received[1].resource, ResourceKind::Project);
    assert_eq!(received[1].entity_id, "prj-3");
    assert_eq!(received[1].source, EventSource::Subscription);
    assert_eq!(received[1].updated_at, parse_rfc3339(t3));

    // Verify watermark catch-up queried all 3 resources from t1b.
    let since_values = captured_since.lock().await;
    assert_eq!(since_values.len(), 3);
    for (_resource, since_str) in since_values.iter() {
        assert_eq!(parse_rfc3339(since_str), parse_rfc3339(t1b));
    }

    assert_eq!(metrics.connections_established, 2);
    assert_eq!(metrics.reconnect_attempts, 1);
    assert_eq!(metrics.server_pings_answered, 1);
    assert_eq!(metrics.subscription_events_delivered, 3);
    assert_eq!(metrics.catchup_events_delivered, 1);
    assert_eq!(metrics.duplicates_suppressed, 2);
    assert_eq!(metrics.last_watermark, Some(parse_rfc3339(t3)));
}

#[tokio::test]
async fn keepalive_pong_timeout_triggers_automatic_reconnect() {
    let ws_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind ws listener");
    let ws_addr = ws_listener.local_addr().expect("ws addr");

    let server = tokio::spawn(async move {
        for conn in 1..=2 {
            let (stream, _) = ws_listener.accept().await.expect("accept ws");
            let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
                .await
                .expect("upgrade ws");

            let _init = ws.next().await.expect("init").expect("init frame");
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();
            let _sub = ws.next().await.expect("sub").expect("sub frame");

            if conn == 1 {
                // Intentionally ignore client ping so keepalive_timeout fires.
                while let Some(Ok(msg)) = ws.next().await {
                    if matches!(msg, Message::Close(_)) {
                        break;
                    }
                }
            } else {
                // On connection #2, respond to client ping with pong and push an event.
                while let Some(Ok(msg)) = ws.next().await {
                    if let Message::Text(text) = msg {
                        let parsed: Value = serde_json::from_str(text.as_ref()).unwrap();
                        if parsed["type"] == "ping" {
                            ws.send(Message::Text(
                                serde_json::to_string(&ServerMessage::Pong { payload: None })
                                    .unwrap()
                                    .into(),
                            ))
                            .await
                            .unwrap();
                            let evt = ServerMessage::Next {
                                id: "sub-1".into(),
                                payload: json!({
                                    "data": {
                                        "issueUpdated": {
                                            "id": "iss-recovered",
                                            "updatedAt": "2026-06-01T12:00:00Z"
                                        }
                                    }
                                }),
                            };
                            ws.send(Message::Text(serde_json::to_string(&evt).unwrap().into()))
                                .await
                                .unwrap();
                        }
                    } else if matches!(msg, Message::Close(_)) {
                        break;
                    }
                }
            }
        }
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.http_url = "http://127.0.0.1:1/graphql".to_string();
    cfg.keepalive_interval = Duration::from_millis(40);
    cfg.keepalive_timeout = Duration::from_millis(80);
    cfg.backoff = BackoffPolicy {
        initial: Duration::from_millis(15),
        max: Duration::from_millis(50),
        multiplier: 2.0,
        jitter_ratio: 0.0,
    };

    let client = LinearSubscriptionClient::new(cfg).expect("client");
    let (event_tx, mut event_rx) = mpsc::channel(8);
    let (cmd_tx, cmd_rx) = mpsc::channel(8);

    let runner = tokio::spawn(async move {
        client
            .run_with_reconnect(
                vec![SubscriptionOperation::new(
                    "sub-1",
                    "subscription { issueUpdated { id updatedAt } }",
                )],
                event_tx,
                cmd_rx,
                None,
                None,
                Some(3),
            )
            .await
            .expect("runner ok")
    });

    let recovered = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("recovered event timeout")
        .expect("recovered event");
    assert_eq!(recovered.entity_id, "iss-recovered");

    cmd_tx
        .send(SessionCommand::Shutdown)
        .await
        .expect("shutdown");
    let metrics = runner.await.expect("runner join");
    server.await.expect("server join");

    assert_eq!(metrics.connections_established, 2);
    assert_eq!(metrics.reconnect_attempts, 1);
    assert!(metrics.keepalive_pings_sent >= 2);
    assert!(metrics.keepalive_pongs_received >= 1);

    // Quick sanity check that ClientMessage::complete formats properly too.
    let complete_json = ClientMessage::complete("sub-1").to_json().unwrap();
    assert_eq!(complete_json, r#"{"type":"complete","id":"sub-1"}"#);
}

#[tokio::test]
async fn catchup_follows_has_next_page_cursors_and_errors_when_cap_exceeded() {
    let seen_cursors = Arc::new(Mutex::new(Vec::<Option<String>>::new()));
    let seen_cursors_clone = Arc::clone(&seen_cursors);

    let router = Router::new()
        .route(
            "/graphql",
            post(
                |State(cursors): State<Arc<Mutex<Vec<Option<String>>>>>,
                 Json(body): Json<Value>| async move {
                    let query = body
                        .get("query")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let after = body
                        .pointer("/variables/after")
                        .and_then(Value::as_str)
                        .map(str::to_string);

                    if query.contains("DispatchCatchUpIssues") {
                        cursors.lock().await.push(after.clone());
                        match after.as_deref() {
                            None => Json(json!({
                                "data": {
                                    "issues": {
                                        "pageInfo": { "hasNextPage": true, "endCursor": "cursor-page-1" },
                                        "nodes": [
                                            { "id": "iss-1", "createdAt": "2026-06-01T10:00:00Z", "updatedAt": "2026-06-01T10:00:00Z" },
                                            { "id": "iss-2", "createdAt": "2026-06-01T10:01:00Z", "updatedAt": "2026-06-01T10:01:00Z" }
                                        ]
                                    }
                                }
                            })),
                            Some("cursor-page-1") => Json(json!({
                                "data": {
                                    "issues": {
                                        "pageInfo": { "hasNextPage": false, "endCursor": "cursor-page-2" },
                                        "nodes": [
                                            { "id": "iss-3", "createdAt": "2026-06-01T10:02:00Z", "updatedAt": "2026-06-01T10:02:00Z" }
                                        ]
                                    }
                                }
                            })),
                            other => panic!("unexpected cursor {other:?}"),
                        }
                    } else if query.contains("DispatchCatchUpComments") {
                        Json(json!({
                            "data": {
                                "comments": {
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
                },
            ),
        )
        .with_state(seen_cursors_clone);

    let base = spawn_http_mock(router).await;
    let http = LinearHttpClient::new(
        format!("{base}/graphql"),
        LinearAuth::personal_api_key(TEST_API_KEY),
        Duration::from_secs(5),
    )
    .expect("http client");

    let since = parse_rfc3339("2026-06-01T09:59:00Z");
    let events = http
        .fetch_catchup_since(since, 2)
        .await
        .expect("paginated catchup");
    let ids: Vec<&str> = events.iter().map(|e| e.entity_id.as_str()).collect();
    assert_eq!(ids, vec!["iss-1", "iss-2", "iss-3"]);
    assert_eq!(
        *seen_cursors.lock().await,
        vec![None, Some("cursor-page-1".to_string())]
    );

    // Enforcing max_pages_per_resource = 1 must return CatchUpLimitExceeded rather than truncating.
    let err = http
        .fetch_catchup_by_resource(&ResourceWatermarks::uniform(Some(since)), 2, 1)
        .await
        .expect_err("cap must fail explicitly");
    assert!(matches!(
        err,
        LinearSyncError::CatchUpLimitExceeded {
            resource: ResourceKind::Issue,
            pages_fetched: 1,
            max_pages: 1,
        }
    ));
}

#[tokio::test]
async fn failed_catchup_retains_recovery_floor_across_live_events_and_recovers_on_retry() {
    let t1 = "2026-06-01T10:00:00Z";
    let t2 = "2026-06-01T10:01:00Z";
    let t5 = "2026-06-01T10:05:00Z";

    let issue_attempts = Arc::new(AtomicUsize::new(0));
    let seen_comment_sinces = Arc::new(Mutex::new(Vec::<String>::new()));

    let state = (
        Arc::clone(&issue_attempts),
        Arc::clone(&seen_comment_sinces),
    );
    let http_router = Router::new()
        .route(
            "/graphql",
            post(
                move |State((attempts, comment_sinces)): State<RetryCatchupState>,
                      Json(body): Json<Value>| async move {
                    let query = body
                        .get("query")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let since = body
                        .pointer("/variables/since")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string();

                    if query.contains("DispatchCatchUpIssues") {
                        let n = attempts.fetch_add(1, Ordering::SeqCst);
                        if n == 0 {
                            return (
                                StatusCode::SERVICE_UNAVAILABLE,
                                Json(json!({ "error": "transient 503" })),
                            );
                        }
                        return (
                            StatusCode::OK,
                            Json(json!({
                                "data": {
                                    "issues": {
                                        "pageInfo": { "hasNextPage": false, "endCursor": null },
                                        "nodes": [
                                            { "id": "iss-live-5", "createdAt": t5, "updatedAt": t5 }
                                        ]
                                    }
                                }
                            })),
                        );
                    }
                    if query.contains("DispatchCatchUpComments") {
                        // Fail the entire first catch-up sweep (503) so both issues and comments
                        // must retry after live event t5 arrives.
                        if attempts.load(Ordering::SeqCst) <= 1 {
                            return (
                                StatusCode::SERVICE_UNAVAILABLE,
                                Json(json!({ "error": "transient 503" })),
                            );
                        }
                        comment_sinces.lock().await.push(since);
                        return (
                            StatusCode::OK,
                            Json(json!({
                                "data": {
                                    "comments": {
                                        "pageInfo": { "hasNextPage": false, "endCursor": null },
                                        "nodes": [
                                            { "id": "cmt-missed-2", "createdAt": t2, "updatedAt": t2 }
                                        ]
                                    }
                                }
                            })),
                        );
                    }
                    (
                        StatusCode::OK,
                        Json(json!({
                            "data": {
                                "projects": {
                                    "pageInfo": { "hasNextPage": false, "endCursor": null },
                                    "nodes": []
                                }
                            }
                        })),
                    )
                },
            ),
        )
        .with_state(state);
    let http_base = spawn_http_mock(http_router).await;

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("ws addr");
    let ws_server = tokio::spawn(async move {
        for conn in 1..=2 {
            let (stream, _) = ws_listener.accept().await.expect("accept");
            let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
                .await
                .expect("upgrade");
            let _ = ws.next().await;
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();
            let _ = ws.next().await;

            let evt = if conn == 1 {
                ServerMessage::Next {
                    id: "sub-1".into(),
                    payload: json!({
                        "data": {
                            "issueUpdated": { "id": "iss-1", "updatedAt": t1 }
                        }
                    }),
                }
            } else {
                // Live event at t5 arrives while catch-up initially fails with 503.
                ServerMessage::Next {
                    id: "sub-1".into(),
                    payload: json!({
                        "data": {
                            "issueUpdated": { "id": "iss-live-5", "updatedAt": t5 }
                        }
                    }),
                }
            };
            ws.send(Message::Text(serde_json::to_string(&evt).unwrap().into()))
                .await
                .unwrap();

            while let Some(Ok(msg)) = ws.next().await {
                if matches!(msg, Message::Close(_)) {
                    break;
                }
            }
        }
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.http_url = format!("{http_base}/graphql");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.catchup_overlap = Duration::ZERO;
    cfg.backoff = BackoffPolicy {
        initial: Duration::from_millis(25),
        max: Duration::from_millis(50),
        multiplier: 2.0,
        jitter_ratio: 0.0,
    };

    let http_client = LinearHttpClient::new(
        cfg.http_url.clone(),
        cfg.auth.clone(),
        Duration::from_secs(5),
    )
    .expect("http");
    let ws_client = LinearSubscriptionClient::new(cfg).expect("ws");
    let (event_tx, mut event_rx) = mpsc::channel(16);
    let (cmd_tx, cmd_rx) = mpsc::channel(8);

    let runner = tokio::spawn(async move {
        ws_client
            .run_with_reconnect(
                vec![SubscriptionOperation::new(
                    "sub-1",
                    "subscription { issueUpdated { id updatedAt } }",
                )],
                event_tx,
                cmd_rx,
                None,
                Some(http_client),
                Some(3),
            )
            .await
            .expect("runner ok")
    });

    let e1 = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("recv e1")
        .expect("e1");
    assert_eq!(e1.entity_id, "iss-1");

    cmd_tx
        .send(SessionCommand::SimulateDisconnect)
        .await
        .unwrap();

    // Expect live iss-live-5 AND recovered cmt-missed-2 from catch-up retry.
    let e2 = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("recv e2")
        .expect("e2");
    let e3 = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("recv e3")
        .expect("e3");
    // Allow the duplicate `iss-live-5` (sorted after `t2`) in the same catch-up batch to drain.
    tokio::time::sleep(Duration::from_millis(30)).await;

    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let metrics = runner.await.expect("join runner");
    ws_server.await.expect("join server");

    let ids: Vec<&str> = [e2.entity_id.as_str(), e3.entity_id.as_str()].into();
    assert!(ids.contains(&"iss-live-5"));
    assert!(ids.contains(&"cmt-missed-2"));

    // Catch-up failed at least once, retained recovery floor t1 (NOT advanced to t5), and deduplicated iss-live-5.
    assert!(metrics.catchup_failures >= 1);
    assert_eq!(metrics.catchup_events_delivered, 1);
    assert!(metrics.duplicates_suppressed >= 1);
    let sinces = seen_comment_sinces.lock().await;
    assert_eq!(sinces.len(), 1);
    assert_eq!(parse_rfc3339(&sinces[0]), parse_rfc3339(t1));
}

#[tokio::test]
async fn per_resource_watermarks_do_not_skip_older_comment_after_newer_issue() {
    let t1 = "2026-06-01T10:00:00Z";
    let t2 = "2026-06-01T10:02:00Z";
    let t3 = "2026-06-01T10:05:00Z";

    let captured = Arc::new(Mutex::new(BTreeMap::<String, String>::new()));
    let captured_clone = Arc::clone(&captured);

    let http_router = Router::new()
        .route(
            "/graphql",
            post(
                move |State(map): State<Arc<Mutex<BTreeMap<String, String>>>>,
                      Json(body): Json<Value>| async move {
                    let query = body
                        .get("query")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let since = body
                        .pointer("/variables/since")
                        .and_then(Value::as_str)
                        .unwrap_or_default()
                        .to_string();
                    if query.contains("DispatchCatchUpIssues") {
                        map.lock().await.insert("issues".into(), since);
                        Json(json!({
                            "data": { "issues": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                        }))
                    } else if query.contains("DispatchCatchUpComments") {
                        map.lock().await.insert("comments".into(), since);
                        Json(json!({
                            "data": {
                                "comments": {
                                    "pageInfo": { "hasNextPage": false, "endCursor": null },
                                    "nodes": [
                                        { "id": "cmt-missed-t2", "createdAt": t2, "updatedAt": t2 }
                                    ]
                                }
                            }
                        }))
                    } else {
                        map.lock().await.insert("projects".into(), since);
                        Json(json!({
                            "data": { "projects": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                        }))
                    }
                },
            ),
        )
        .with_state(captured_clone);
    let http_base = spawn_http_mock(http_router).await;

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("ws addr");
    let ws_server = tokio::spawn(async move {
        for conn in 1..=2 {
            let (stream, _) = ws_listener.accept().await.expect("accept");
            let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
                .await
                .expect("upgrade");
            let _ = ws.next().await;
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();
            let _ = ws.next().await;

            if conn == 1 {
                // Deliver comment at t1, then issue at t3.
                for evt in [
                    ServerMessage::Next {
                        id: "sub-1".into(),
                        payload: json!({ "data": { "commentCreated": { "id": "cmt-1", "createdAt": t1, "updatedAt": t1 } } }),
                    },
                    ServerMessage::Next {
                        id: "sub-1".into(),
                        payload: json!({ "data": { "issueUpdated": { "id": "iss-3", "updatedAt": t3 } } }),
                    },
                ] {
                    ws.send(Message::Text(serde_json::to_string(&evt).unwrap().into()))
                        .await
                        .unwrap();
                }
            }

            while let Some(Ok(msg)) = ws.next().await {
                if matches!(msg, Message::Close(_)) {
                    break;
                }
            }
        }
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.http_url = format!("{http_base}/graphql");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.catchup_overlap = Duration::ZERO;
    cfg.backoff = BackoffPolicy {
        initial: Duration::from_millis(15),
        max: Duration::from_millis(50),
        multiplier: 2.0,
        jitter_ratio: 0.0,
    };

    let http_client = LinearHttpClient::new(
        cfg.http_url.clone(),
        cfg.auth.clone(),
        Duration::from_secs(5),
    )
    .expect("http");
    let ws_client = LinearSubscriptionClient::new(cfg).expect("ws");
    let (event_tx, mut event_rx) = mpsc::channel(16);
    let (cmd_tx, cmd_rx) = mpsc::channel(8);

    let runner = tokio::spawn(async move {
        ws_client
            .run_with_reconnect(
                vec![SubscriptionOperation::new(
                    "sub-1",
                    "subscription { issueUpdated { id updatedAt } }",
                )],
                event_tx,
                cmd_rx,
                None,
                Some(http_client),
                Some(3),
            )
            .await
            .expect("runner")
    });

    let _ = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .unwrap()
        .unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .unwrap()
        .unwrap();

    cmd_tx
        .send(SessionCommand::SimulateDisconnect)
        .await
        .unwrap();

    let recovered = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("recovered comment")
        .expect("event");
    assert_eq!(recovered.entity_id, "cmt-missed-t2");
    assert_eq!(recovered.source, EventSource::CatchUpQuery);

    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let _metrics = runner.await.expect("runner join");
    ws_server.await.expect("server join");

    let map = captured.lock().await;
    assert_eq!(parse_rfc3339(&map["issues"]), parse_rfc3339(t3));
    assert_eq!(parse_rfc3339(&map["comments"]), parse_rfc3339(t1));
    assert_eq!(parse_rfc3339(&map["projects"]), parse_rfc3339(t1));
}

#[tokio::test]
async fn initial_watermark_triggers_catchup_on_first_connection() {
    let t0 = parse_rfc3339("2026-06-01T09:00:00Z");
    let t1 = "2026-06-01T09:30:00Z";

    let http_router = Router::new().route(
        "/graphql",
        post(move |Json(body): Json<Value>| async move {
            let query = body
                .get("query")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if query.contains("DispatchCatchUpIssues") {
                Json(json!({
                    "data": {
                        "issues": {
                            "pageInfo": { "hasNextPage": false, "endCursor": null },
                            "nodes": [
                                { "id": "iss-from-initial-checkpoint", "createdAt": t1, "updatedAt": t1 }
                            ]
                        }
                    }
                }))
            } else if query.contains("DispatchCatchUpComments") {
                Json(json!({
                    "data": { "comments": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                }))
            } else {
                Json(json!({
                    "data": { "projects": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                }))
            }
        }),
    );
    let http_base = spawn_http_mock(http_router).await;

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("ws addr");
    let ws_server = tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.expect("accept");
        let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
            .await
            .expect("upgrade");
        let _ = ws.next().await;
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();
        let _ = ws.next().await;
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
                    "sub-1",
                    "subscription { issueUpdated { id updatedAt } }",
                )],
                event_tx,
                cmd_rx,
                Some(t0),
                Some(http_client),
                Some(0),
            )
            .await
            .expect("runner")
    });

    let recovered = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("catchup on initial connect")
        .expect("event");
    assert_eq!(recovered.entity_id, "iss-from-initial-checkpoint");
    assert_eq!(recovered.source, EventSource::CatchUpQuery);

    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let metrics = runner.await.expect("join runner");
    ws_server.await.expect("join server");
    assert_eq!(metrics.connections_established, 1);
    assert_eq!(metrics.catchup_events_delivered, 1);
}

#[tokio::test]
async fn slow_catchup_does_not_block_server_pings_or_shutdown() {
    let t0 = parse_rfc3339("2026-06-01T09:00:00Z");

    let http_router = Router::new().route(
        "/graphql",
        post(|Json(body): Json<Value>| async move {
            tokio::time::sleep(Duration::from_millis(250)).await;
            let query = body
                .get("query")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if query.contains("DispatchCatchUpIssues") {
                Json(json!({ "data": { "issues": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } } }))
            } else if query.contains("DispatchCatchUpComments") {
                Json(json!({ "data": { "comments": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } } }))
            } else {
                Json(json!({ "data": { "projects": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } } }))
            }
        }),
    );
    let http_base = spawn_http_mock(http_router).await;

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("ws addr");
    let ping_rtt = Arc::new(Mutex::new(None::<Duration>));
    let ping_rtt_server = Arc::clone(&ping_rtt);

    let ws_server = tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.expect("accept");
        let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
            .await
            .expect("upgrade");
        let _ = ws.next().await;
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();
        let _ = ws.next().await;

        // Immediately send server ping while slow catch-up (250ms * 3) is running.
        let started = Instant::now();
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::Ping {
                payload: Some(json!({"during_catchup": true})),
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

        let pong = tokio::time::timeout(Duration::from_millis(150), ws.next())
            .await
            .expect("client must answer ping while catch-up is in flight")
            .expect("frame")
            .expect("ok frame");
        let parsed: Value = serde_json::from_str(pong.to_text().unwrap()).unwrap();
        assert_eq!(parsed["type"], "pong");
        *ping_rtt_server.lock().await = Some(started.elapsed());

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
    let http_client = LinearHttpClient::new(
        cfg.http_url.clone(),
        cfg.auth.clone(),
        Duration::from_secs(5),
    )
    .expect("http");
    let ws_client = LinearSubscriptionClient::new(cfg).expect("ws");
    let (event_tx, _event_rx) = mpsc::channel(8);
    let (cmd_tx, cmd_rx) = mpsc::channel(8);

    let runner = tokio::spawn(async move {
        ws_client
            .run_with_reconnect(
                vec![SubscriptionOperation::new(
                    "sub-1",
                    "subscription { issueUpdated { id updatedAt } }",
                )],
                event_tx,
                cmd_rx,
                Some(t0),
                Some(http_client),
                Some(0),
            )
            .await
            .expect("runner")
    });

    // Wait until server confirmed pong arrived quickly, then shut down immediately while catch-up
    // is still sleeping.
    let deadline = Instant::now() + Duration::from_secs(2);
    while ping_rtt.lock().await.is_none() && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(ping_rtt.lock().await.is_some());

    let shutdown_started = Instant::now();
    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let metrics = tokio::time::timeout(Duration::from_millis(200), runner)
        .await
        .expect("shutdown must not wait for slow catch-up")
        .expect("runner join");
    assert!(shutdown_started.elapsed() < Duration::from_millis(200));
    assert_eq!(metrics.server_pings_answered, 1);
    ws_server.await.expect("server join");
}

#[tokio::test]
async fn full_consumer_channel_keeps_pings_responsive_and_drop_does_not_count_undelivered() {
    let t1 = "2026-06-01T10:00:00Z";
    let t2 = "2026-06-01T10:05:00Z";

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("ws addr");
    let pong_received = Arc::new(AtomicUsize::new(0));
    let pong_received_server = Arc::clone(&pong_received);

    let ws_server = tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.expect("accept");
        let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
            .await
            .expect("upgrade");
        let _ = ws.next().await;
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();
        let _ = ws.next().await;

        // Send 2 events into a capacity-1 channel without the consumer reading yet.
        for (id, ts) in [("iss-1", t1), ("iss-2", t2)] {
            let evt = ServerMessage::Next {
                id: "sub-1".into(),
                payload: json!({ "data": { "issueUpdated": { "id": id, "updatedAt": ts } } }),
            };
            ws.send(Message::Text(serde_json::to_string(&evt).unwrap().into()))
                .await
                .unwrap();
        }

        // Send a server ping while channel is full — client MUST still answer promptly.
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::Ping {
                payload: Some(json!({"bp": 1})),
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

        let pong = tokio::time::timeout(Duration::from_secs(2), ws.next())
            .await
            .expect("pong under backpressure")
            .expect("frame")
            .expect("ok");
        let parsed: Value = serde_json::from_str(pong.to_text().unwrap()).unwrap();
        assert_eq!(parsed["type"], "pong");
        pong_received_server.fetch_add(1, Ordering::SeqCst);

        while let Some(Ok(msg)) = ws.next().await {
            if matches!(msg, Message::Close(_)) {
                break;
            }
        }
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.http_url = "http://127.0.0.1:1/graphql".into();

    let ws_client = LinearSubscriptionClient::new(cfg).expect("ws");
    // Capacity 1: first event fills the channel, second waits in pending_delivery.
    let (event_tx, event_rx) = mpsc::channel(1);
    let (_cmd_tx, cmd_rx) = mpsc::channel(8);

    let runner = tokio::spawn(async move {
        ws_client
            .run_with_reconnect(
                vec![SubscriptionOperation::new(
                    "sub-1",
                    "subscription { issueUpdated { id updatedAt } }",
                )],
                event_tx,
                cmd_rx,
                None,
                None,
                Some(0),
            )
            .await
            .expect("runner")
    });

    let deadline = Instant::now() + Duration::from_secs(3);
    while pong_received.load(Ordering::SeqCst) == 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(pong_received.load(Ordering::SeqCst), 1);

    // Drop consumer while iss-2 is still waiting for channel capacity.
    drop(event_rx);

    let metrics = tokio::time::timeout(Duration::from_secs(3), runner)
        .await
        .expect("runner exits on receiver drop")
        .expect("runner join");
    ws_server.await.expect("server join");

    // Only iss-1 was accepted into event_tx; iss-2 must NOT inflate metrics or watermark.
    assert_eq!(metrics.subscription_events_delivered, 1);
    assert_eq!(metrics.last_watermark, Some(parse_rfc3339(t1)));
    assert_eq!(metrics.server_pings_answered, 1);
}

#[tokio::test]
async fn server_subscription_error_and_complete_resubscribe_and_bound_error_retention() {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("ws addr");

    let ws_server = tokio::spawn(async move {
        for conn in 1..=2 {
            let (stream, _) = ws_listener.accept().await.expect("accept");
            let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
                .await
                .expect("upgrade");
            let _ = ws.next().await;
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();
            let first_sub = ws.next().await.expect("sub1").expect("frame");
            let first_sub_val: Value = serde_json::from_str(first_sub.to_text().unwrap()).unwrap();
            assert_eq!(first_sub_val["type"], "subscribe");

            if conn == 1 {
                // Unexpectedly complete the subscription -> client should resubscribe in-session.
                ws.send(Message::Text(
                    serde_json::to_string(&ServerMessage::Complete { id: "sub-1".into() })
                        .unwrap()
                        .into(),
                ))
                .await
                .unwrap();

                let resub = ws.next().await.expect("resub").expect("frame");
                let resub_val: Value = serde_json::from_str(resub.to_text().unwrap()).unwrap();
                assert_eq!(resub_val["type"], "subscribe");
                assert_eq!(resub_val["id"], "sub-1");

                // Now send a huge secret-bearing error -> exhausts in-session retry -> reconnects.
                let huge_payload = format!("{} {}", TEST_API_KEY, "x".repeat(2000));
                ws.send(Message::Text(
                    serde_json::to_string(&ServerMessage::Error {
                        id: "sub-1".into(),
                        payload: json!([{ "message": huge_payload }]),
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();

                while let Some(Ok(msg)) = ws.next().await {
                    if matches!(msg, Message::Close(_)) {
                        break;
                    }
                }
            } else {
                // Connection #2 recovers and delivers an event.
                ws.send(Message::Text(
                    serde_json::to_string(&ServerMessage::Next {
                        id: "sub-1".into(),
                        payload: json!({
                            "data": { "issueUpdated": { "id": "iss-recovered", "updatedAt": "2026-06-01T12:00:00Z" } }
                        }),
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();

                while let Some(Ok(msg)) = ws.next().await {
                    if matches!(msg, Message::Close(_)) {
                        break;
                    }
                }
            }
        }
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.http_url = "http://127.0.0.1:1/graphql".into();
    cfg.backoff = BackoffPolicy {
        initial: Duration::from_millis(15),
        max: Duration::from_millis(50),
        multiplier: 2.0,
        jitter_ratio: 0.0,
    };

    let client = LinearSubscriptionClient::new(cfg).expect("client");
    let (event_tx, mut event_rx) = mpsc::channel(8);
    let (cmd_tx, cmd_rx) = mpsc::channel(8);

    let runner = tokio::spawn(async move {
        client
            .run_with_reconnect(
                vec![SubscriptionOperation::new(
                    "sub-1",
                    "subscription { issueUpdated { id updatedAt } }",
                )],
                event_tx,
                cmd_rx,
                None,
                None,
                Some(3),
            )
            .await
            .expect("runner")
    });

    let evt = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("recovered event")
        .expect("event");
    assert_eq!(evt.entity_id, "iss-recovered");

    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let metrics = runner.await.expect("runner join");
    ws_server.await.expect("server join");

    assert_eq!(metrics.connections_established, 2);
    assert_eq!(metrics.subscription_error_count, 1);
    assert_eq!(metrics.subscription_errors.len(), 1);
    assert!(!metrics.subscription_errors[0].contains(TEST_API_KEY));
    assert!(metrics.subscription_errors[0].len() <= 520);
}

#[tokio::test]
async fn subscription_envelope_with_event_id_deduplicates_against_http_catchup() {
    let t1 = "2026-06-01T10:00:00Z";

    let http_router = Router::new().route(
        "/graphql",
        post(move |Json(body): Json<Value>| async move {
            let query = body
                .get("query")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if query.contains("DispatchCatchUpIssues") {
                Json(json!({
                    "data": {
                        "issues": {
                            "pageInfo": { "hasNextPage": false, "endCursor": null },
                            "nodes": [
                                { "id": "iss-env-1", "createdAt": t1, "updatedAt": t1 }
                            ]
                        }
                    }
                }))
            } else if query.contains("DispatchCatchUpComments") {
                Json(json!({ "data": { "comments": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } } }))
            } else {
                Json(json!({ "data": { "projects": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } } }))
            }
        }),
    );
    let http_base = spawn_http_mock(http_router).await;

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("ws addr");
    let ws_server = tokio::spawn(async move {
        for conn in 1..=2 {
            let (stream, _) = ws_listener.accept().await.expect("accept");
            let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
                .await
                .expect("upgrade");
            let _ = ws.next().await;
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();
            let _ = ws.next().await;

            if conn == 1 {
                // Live envelope carrying `eventId` must still dedupe against HTTP catch-up.
                ws.send(Message::Text(
                    serde_json::to_string(&ServerMessage::Next {
                        id: "sub-1".into(),
                        payload: json!({
                            "data": {
                                "issueUpdated": {
                                    "eventId": "evt-unique-envelope-id",
                                    "action": "update",
                                    "type": "Issue",
                                    "data": {
                                        "id": "iss-env-1",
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
            } else {
                ws.send(Message::Text(
                    serde_json::to_string(&ServerMessage::Next {
                        id: "sub-1".into(),
                        payload: json!({
                            "data": {
                                "issueUpdated": { "id": "iss-after-reconnect", "updatedAt": "2026-06-01T10:05:00Z" }
                            }
                        }),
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
        }
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.http_url = format!("{http_base}/graphql");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.catchup_overlap = Duration::ZERO;
    cfg.backoff = BackoffPolicy {
        initial: Duration::from_millis(15),
        max: Duration::from_millis(50),
        multiplier: 2.0,
        jitter_ratio: 0.0,
    };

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
                    "sub-1",
                    "subscription { issueUpdated { id updatedAt } }",
                )],
                event_tx,
                cmd_rx,
                None,
                Some(http_client),
                Some(3),
            )
            .await
            .expect("runner")
    });

    let first = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.entity_id, "iss-env-1");

    cmd_tx
        .send(SessionCommand::SimulateDisconnect)
        .await
        .unwrap();

    // Wait for post-reconnect live event; allow brief time for catch-up batch to complete & dedupe.
    let second = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.entity_id, "iss-after-reconnect");
    tokio::time::sleep(Duration::from_millis(80)).await;

    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let metrics = runner.await.expect("runner join");
    ws_server.await.expect("server join");

    assert_eq!(metrics.subscription_events_delivered, 2);
    assert_eq!(metrics.catchup_events_delivered, 0);
    assert_eq!(metrics.duplicates_suppressed, 1);
}

#[tokio::test]
async fn immediate_post_subscribe_close_does_not_reset_backoff() {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("ws addr");

    let ws_server = tokio::spawn(async move {
        for _ in 0..4 {
            let (stream, _) = ws_listener.accept().await.expect("accept");
            let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
                .await
                .expect("upgrade");
            let _ = ws.next().await;
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();
            let _ = ws.next().await;
            // Immediately close with transient restart code 1012 before any event/pong.
            let _ = ws
                .close(Some(CloseFrame {
                    code: CloseCode::Restart,
                    reason: "service restart".into(),
                }))
                .await;
        }
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.http_url = "http://127.0.0.1:1/graphql".into();
    cfg.keepalive_interval = Duration::from_secs(30);
    cfg.backoff = BackoffPolicy {
        initial: Duration::from_millis(40),
        max: Duration::from_millis(160),
        multiplier: 2.0,
        jitter_ratio: 0.0,
    };

    let client = LinearSubscriptionClient::new(cfg).expect("client");
    let (event_tx, _event_rx) = mpsc::channel(8);
    let (_cmd_tx, cmd_rx) = mpsc::channel(8);

    let started = Instant::now();
    let metrics = client
        .run_with_reconnect(
            vec![SubscriptionOperation::new(
                "sub-1",
                "subscription { issueUpdated { id updatedAt } }",
            )],
            event_tx,
            cmd_rx,
            None,
            None,
            Some(3),
        )
        .await
        .expect("runner exits after max_reconnects");
    let elapsed = started.elapsed();
    ws_server.await.expect("server join");

    // Without backoff reset: 40ms + 80ms + 160ms = 280ms (vs 120ms if backoff had reset each time).
    assert_eq!(metrics.reconnect_attempts, 3);
    assert!(
        elapsed >= Duration::from_millis(240),
        "expected exponential backoff >= 240ms, got {elapsed:?}"
    );
}

#[tokio::test]
async fn fatal_close_codes_and_http_401_fail_fast_even_without_max_reconnects() {
    // 1. HTTP 401 upgrade rejection fails fast with AuthRejected.
    let http_401 = Router::new().route(
        "/graphql",
        get(|| async { (StatusCode::UNAUTHORIZED, "bad token") }),
    );
    let base_401 = spawn_http_mock(http_401).await;
    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.ws_url = format!("{}/graphql", base_401.replacen("http://", "ws://", 1));
    cfg.http_url = format!("{base_401}/graphql");
    let client = LinearSubscriptionClient::new(cfg).expect("client");
    let (event_tx, _event_rx) = mpsc::channel(4);
    let (_cmd_tx, cmd_rx) = mpsc::channel(4);
    let err = client
        .run_with_reconnect(vec![], event_tx, cmd_rx, None, None, None)
        .await
        .expect_err("HTTP 401 must fail fast");
    assert!(matches!(
        err,
        LinearSyncError::AuthRejected { code: 401, .. }
    ));

    // 2. Handshake close 4401 fails fast with AuthRejected.
    let ws_listener_4401 = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr_4401 = ws_listener_4401.local_addr().expect("addr");
    let srv_4401 = tokio::spawn(async move {
        let (stream, _) = ws_listener_4401.accept().await.expect("accept");
        let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
            .await
            .expect("upgrade");
        let _ = ws.next().await;
        let _ = ws
            .close(Some(CloseFrame {
                code: CloseCode::Library(4401),
                reason: "Unauthorized".into(),
            }))
            .await;
    });
    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.ws_url = format!("ws://{ws_addr_4401}/graphql");
    cfg.http_url = "http://127.0.0.1:1/graphql".into();
    let client = LinearSubscriptionClient::new(cfg).expect("client");
    let (event_tx, _event_rx) = mpsc::channel(4);
    let (_cmd_tx, cmd_rx) = mpsc::channel(4);
    let err = client
        .run_with_reconnect(vec![], event_tx, cmd_rx, None, None, None)
        .await
        .expect_err("4401 must fail fast");
    srv_4401.await.expect("join 4401");
    assert!(matches!(
        err,
        LinearSyncError::AuthRejected { code: 4401, .. }
    ));

    // 3. Mid-session close 4400 fails fast with FatalProtocolRejection.
    let ws_listener_4400 = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr_4400 = ws_listener_4400.local_addr().expect("addr");
    let srv_4400 = tokio::spawn(async move {
        let (stream, _) = ws_listener_4400.accept().await.expect("accept");
        let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
            .await
            .expect("upgrade");
        let _ = ws.next().await;
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();
        let _ = ws.next().await;
        let _ = ws
            .close(Some(CloseFrame {
                code: CloseCode::Library(4400),
                reason: "Invalid message".into(),
            }))
            .await;
    });
    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.ws_url = format!("ws://{ws_addr_4400}/graphql");
    cfg.http_url = "http://127.0.0.1:1/graphql".into();
    let client = LinearSubscriptionClient::new(cfg).expect("client");
    let (event_tx, _event_rx) = mpsc::channel(4);
    let (_cmd_tx, cmd_rx) = mpsc::channel(4);
    let err = client
        .run_with_reconnect(
            vec![SubscriptionOperation::new(
                "sub-1",
                "subscription { issueUpdated { id } }",
            )],
            event_tx,
            cmd_rx,
            None,
            None,
            None,
        )
        .await
        .expect_err("4400 must fail fast");
    srv_4400.await.expect("join 4400");
    assert!(matches!(
        err,
        LinearSyncError::FatalProtocolRejection { code: 4400, .. }
    ));

    // 4. Close code 4429 is retryable with backoff and recovers on subsequent connection.
    let ws_listener_4429 = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr_4429 = ws_listener_4429.local_addr().expect("addr");
    let srv_4429 = tokio::spawn(async move {
        for conn in 1..=2 {
            let (stream, _) = ws_listener_4429.accept().await.expect("accept");
            let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
                .await
                .expect("upgrade");
            let _ = ws.next().await;
            if conn == 1 {
                let _ = ws
                    .close(Some(CloseFrame {
                        code: CloseCode::Library(4429),
                        reason: "Too many initialisation requests".into(),
                    }))
                    .await;
            } else {
                ws.send(Message::Text(
                    serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                        .unwrap()
                        .into(),
                ))
                .await
                .unwrap();
                let _ = ws.next().await;
                ws.send(Message::Text(
                    serde_json::to_string(&ServerMessage::Next {
                        id: "sub-1".into(),
                        payload: json!({
                            "data": { "issueUpdated": { "id": "iss-after-4429", "updatedAt": "2026-06-01T12:00:00Z" } }
                        }),
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();
                while let Some(Ok(msg)) = ws.next().await {
                    if matches!(msg, Message::Close(_)) {
                        break;
                    }
                }
            }
        }
    });
    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.ws_url = format!("ws://{ws_addr_4429}/graphql");
    cfg.http_url = "http://127.0.0.1:1/graphql".into();
    cfg.backoff = BackoffPolicy {
        initial: Duration::from_millis(15),
        max: Duration::from_millis(40),
        multiplier: 2.0,
        jitter_ratio: 0.0,
    };
    let client = LinearSubscriptionClient::new(cfg).expect("client");
    let (event_tx, mut event_rx) = mpsc::channel(4);
    let (cmd_tx, cmd_rx) = mpsc::channel(4);
    let runner = tokio::spawn(async move {
        client
            .run_with_reconnect(
                vec![SubscriptionOperation::new(
                    "sub-1",
                    "subscription { issueUpdated { id } }",
                )],
                event_tx,
                cmd_rx,
                None,
                None,
                None,
            )
            .await
            .expect("4429 must recover on reconnect")
    });
    let evt = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("recv after 4429")
        .expect("event");
    assert_eq!(evt.entity_id, "iss-after-4429");
    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let metrics = runner.await.expect("join runner");
    srv_4429.await.expect("join 4429");
    assert_eq!(metrics.reconnect_attempts, 1);
}

#[tokio::test]
async fn run_with_reconnect_rejects_mismatched_websocket_subprotocol() {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("addr");

    let srv = tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.expect("accept");
        let _ws = accept_hdr_async(stream, |_req: &WsRequest, mut resp: WsResponse| {
            resp.headers_mut().insert(
                "sec-websocket-protocol",
                "graphql-ws".parse().expect("header"),
            );
            Ok(resp)
        })
        .await
        .expect("upgrade");
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.http_url = "http://127.0.0.1:1/graphql".into();
    let client = LinearSubscriptionClient::new(cfg).expect("client");
    let (event_tx, _event_rx) = mpsc::channel(4);
    let (_cmd_tx, cmd_rx) = mpsc::channel(4);

    let err = client
        .run_with_reconnect(vec![], event_tx, cmd_rx, None, None, None)
        .await
        .expect_err("legacy graphql-ws subprotocol must be rejected");
    srv.await.expect("server join");
    assert!(matches!(
        err,
        LinearSyncError::FatalProtocolRejection { code: 4406, .. }
    ));
}

#[tokio::test]
async fn http_client_enforces_response_size_limit_and_url_security() {
    // Plaintext remote HTTP URL and zero timeout are rejected directly in LinearHttpClient::new.
    assert!(matches!(
        LinearHttpClient::new(
            "http://api.linear.app/graphql",
            LinearAuth::personal_api_key(TEST_API_KEY),
            Duration::from_secs(5),
        ),
        Err(LinearSyncError::InvalidEndpoint {
            field: "LINEAR_GRAPHQL_URL",
            ..
        })
    ));
    assert!(matches!(
        LinearHttpClient::new(
            "https://api.linear.app/graphql",
            LinearAuth::personal_api_key(TEST_API_KEY),
            Duration::ZERO,
        ),
        Err(LinearSyncError::InvalidConfig {
            field: "http_timeout",
            ..
        })
    ));

    let router = Router::new()
        .route(
            "/oversized-200",
            post(|| async {
                let padding = "a".repeat(8 * 1024);
                Json(json!({ "data": { "pad": padding } }))
            }),
        )
        .route(
            "/oversized-500",
            post(|| async {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    format!("boom {TEST_API_KEY} {}", "z".repeat(128 * 1024)),
                )
            }),
        );
    let base = spawn_http_mock(router).await;

    let http_200 = LinearHttpClient::new(
        format!("{base}/oversized-200"),
        LinearAuth::personal_api_key(TEST_API_KEY),
        Duration::from_secs(5),
    )
    .expect("client")
    .with_max_response_bytes(2048)
    .expect("max bytes");
    let err = http_200
        .introspect_schema()
        .await
        .expect_err("oversized 200 must fail");
    assert!(matches!(
        err,
        LinearSyncError::ResponseTooLarge { max_bytes: 2048 }
    ));

    let http_500 = LinearHttpClient::new(
        format!("{base}/oversized-500"),
        LinearAuth::personal_api_key(TEST_API_KEY),
        Duration::from_secs(5),
    )
    .expect("client");
    let err = http_500
        .introspect_schema()
        .await
        .expect_err("500 must fail");
    match err {
        LinearSyncError::HttpStatus {
            status,
            body_snippet,
        } => {
            assert_eq!(status, 500);
            assert!(!body_snippet.contains(TEST_API_KEY));
            assert!(body_snippet.contains("[REDACTED]"));
            assert!(body_snippet.len() <= 310);
        }
        other => panic!("expected HttpStatus, got {other:?}"),
    }
}

#[tokio::test]
async fn probe_with_subscription_and_gate_evaluation_verify_all_requirements() {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("addr");

    let srv = tokio::spawn(async move {
        // Case 0: accepted (echoes barrier pong payload, no error during grace window)
        // Case 1: immediately rejected with Error
        // Case 2: sends unsolicited pong + matching barrier pong, then delayed async Error in grace window
        for mode in 0..3 {
            let (stream, _) = ws_listener.accept().await.expect("accept");
            let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
                .await
                .expect("upgrade");
            let _ = ws.next().await;
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();

            // Keepalive ping/pong
            let _ping = ws.next().await.expect("ping").expect("frame");
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::Pong { payload: None })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();

            // Subscribe probe + barrier ping
            let sub = ws.next().await.expect("sub").expect("frame");
            let sub_val: Value = serde_json::from_str(sub.to_text().unwrap()).unwrap();
            assert_eq!(sub_val["type"], "subscribe");
            let sub_id = sub_val["id"].as_str().unwrap().to_string();
            let _barrier_ping = ws.next().await.expect("barrier ping").expect("frame");

            match mode {
                0 => {
                    // Spec-compliant graphql-transport-ws server replying `{"type":"pong"}`
                    // without echoing `ping.payload` must succeed after the observation window.
                    ws.send(Message::Text(
                        serde_json::to_string(&ServerMessage::Pong { payload: None })
                            .unwrap()
                            .into(),
                    ))
                    .await
                    .unwrap();
                    let complete = ws.next().await.expect("complete").expect("frame");
                    let complete_val: Value =
                        serde_json::from_str(complete.to_text().unwrap()).unwrap();
                    assert_eq!(complete_val["type"], "complete");
                }
                1 => {
                    ws.send(Message::Text(
                        serde_json::to_string(&ServerMessage::Error {
                            id: sub_id,
                            payload: json!([{ "message": "subscriptions disabled" }]),
                        })
                        .unwrap()
                        .into(),
                    ))
                    .await
                    .unwrap();
                }
                _ => {
                    // Unsolicited empty pong must NOT shorten observation to 150ms: an async
                    // Error arriving 220ms later (> 150ms correlated grace) must still be caught.
                    ws.send(Message::Text(
                        serde_json::to_string(&ServerMessage::Pong { payload: None })
                            .unwrap()
                            .into(),
                    ))
                    .await
                    .unwrap();
                    tokio::time::sleep(Duration::from_millis(220)).await;
                    ws.send(Message::Text(
                        serde_json::to_string(&ServerMessage::Error {
                            id: sub_id,
                            payload: json!([{ "message": "async authorization error" }]),
                        })
                        .unwrap()
                        .into(),
                    ))
                    .await
                    .unwrap();
                }
            }
        }
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.http_url = "http://127.0.0.1:1/graphql".into();
    let client = LinearSubscriptionClient::new(cfg).expect("client");
    let op = SubscriptionOperation::new("probe-sub", "subscription { issueUpdated { id } }");

    let accepted_ws = client
        .probe_websocket_endpoint_with_subscription(Some(&op))
        .await;
    assert_eq!(accepted_ws.subscribe_accepted, Some(true));
    assert!(accepted_ws.subscribe_error.is_none());

    let rejected_ws = client
        .probe_websocket_endpoint_with_subscription(Some(&op))
        .await;
    assert_eq!(rejected_ws.subscribe_accepted, Some(false));
    assert!(rejected_ws.subscribe_error.is_some());

    let delayed_rejected_ws = client
        .probe_websocket_endpoint_with_subscription(Some(&op))
        .await;
    assert_eq!(delayed_rejected_ws.subscribe_accepted, Some(false));
    assert!(
        delayed_rejected_ws
            .subscribe_error
            .as_deref()
            .is_some_and(|e| e.contains("async authorization error"))
    );
    srv.await.expect("server join");

    let ok_schema = SchemaIntrospectionReport {
        http_status: 200,
        latency_ms: 10,
        viewer_authenticated: true,
        query_type_name: Some("Query".into()),
        mutation_type_name: Some("Mutation".into()),
        subscription_type_name: Some("Subscription".into()),
        subscription_fields: vec![IntrospectedField {
            name: "issueUpdated".into(),
            description: None,
            return_type: "Issue".into(),
            arg_names: vec![],
        }],
        subscription_object_type_kind: Some("OBJECT".into()),
        subscription_object_field_names: vec!["issueUpdated".into()],
        graphql_errors: vec![],
    };
    let ok_catchup = CatchUpProbeResult {
        succeeded: true,
        latency_ms: 12,
        since: Utc::now(),
        recovered_count: 1,
        sample_shapes: vec![],
        error: None,
    };

    let (pass, gap) = evaluate_private_subscription_gate(&ok_schema, &accepted_ws, &ok_catchup);
    assert!(pass, "unexpected gap: {gap:?}");

    // Rejected subscribe fails gate.
    let (pass_sub, gap_sub) =
        evaluate_private_subscription_gate(&ok_schema, &rejected_ws, &ok_catchup);
    assert!(!pass_sub);
    assert!(gap_sub.unwrap().contains("subscribe"));

    // Wrong subprotocol fails gate.
    let bad_proto_ws = WebSocketProbeResult {
        negotiated_subprotocol: Some("graphql-ws".into()),
        ..accepted_ws.clone()
    };
    let (pass_proto, gap_proto) =
        evaluate_private_subscription_gate(&ok_schema, &bad_proto_ws, &ok_catchup);
    assert!(!pass_proto);
    assert!(gap_proto.unwrap().contains("subprotocol"));

    // Failed keepalive fails gate.
    let bad_ka_ws = WebSocketProbeResult {
        keepalive_pong_received: false,
        ..accepted_ws.clone()
    };
    let (pass_ka, gap_ka) = evaluate_private_subscription_gate(&ok_schema, &bad_ka_ws, &ok_catchup);
    assert!(!pass_ka);
    assert!(gap_ka.unwrap().contains("keepalive"));

    // Failed catch-up fails gate.
    let bad_catchup = CatchUpProbeResult {
        succeeded: false,
        error: Some("HTTP 500".into()),
        ..ok_catchup
    };
    let (pass_cu, gap_cu) =
        evaluate_private_subscription_gate(&ok_schema, &accepted_ws, &bad_catchup);
    assert!(!pass_cu);
    assert!(gap_cu.unwrap().contains("catch-up"));
}

#[tokio::test]
async fn in_session_resubscribe_triggers_catchup_for_gap_between_complete_and_resubscribe() {
    let t1 = "2026-06-01T10:00:00Z";
    let t2 = "2026-06-01T10:01:00Z";

    let http_router = Router::new().route(
        "/graphql",
        post(move |Json(body): Json<Value>| async move {
            let query = body
                .get("query")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if query.contains("DispatchCatchUpIssues") {
                Json(json!({
                    "data": {
                        "issues": {
                            "pageInfo": { "hasNextPage": false, "endCursor": null },
                            "nodes": [
                                { "id": "iss-missed-during-resub", "createdAt": t2, "updatedAt": t2 }
                            ]
                        }
                    }
                }))
            } else if query.contains("DispatchCatchUpComments") {
                Json(json!({ "data": { "comments": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } } }))
            } else {
                Json(json!({ "data": { "projects": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } } }))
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
        let _ = ws.next().await;
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();
        let _ = ws.next().await;

        // Deliver initial event at t1, then terminate subscription with Complete so client resubscribes in-session.
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::Next {
                id: "sub-1".into(),
                payload: json!({ "data": { "issueUpdated": { "id": "iss-1", "updatedAt": t1 } } }),
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::Complete { id: "sub-1".into() })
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
                    "sub-1",
                    "subscription { issueUpdated { id updatedAt } }",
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

    let first = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.entity_id, "iss-1");

    // In-session resubscribe must trigger HTTP catch-up without needing a socket reconnect.
    let recovered = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("catchup after in-session resubscribe")
        .expect("event");
    assert_eq!(recovered.entity_id, "iss-missed-during-resub");
    assert_eq!(recovered.source, EventSource::CatchUpQuery);

    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let metrics = runner.await.expect("join runner");
    ws_server.await.expect("join server");
    assert_eq!(metrics.connections_established, 1);
    assert_eq!(metrics.catchup_events_delivered, 1);
}

#[tokio::test]
async fn disconnect_before_first_event_uses_session_floor_and_exit_preserves_pending_floor() {
    let t_recovered = "2026-06-01T10:01:00Z";
    let t_live_ahead = "2026-06-01T10:10:00Z";

    // Part 1: Disconnect on connection #1 before any event arrives still runs catch-up using
    // the session-start disconnect floor.
    let http_router = Router::new().route(
        "/graphql",
        post(move |Json(body): Json<Value>| async move {
            let query = body
                .get("query")
                .and_then(Value::as_str)
                .unwrap_or_default();
            if query.contains("DispatchCatchUpIssues") {
                Json(json!({
                    "data": {
                        "issues": {
                            "pageInfo": { "hasNextPage": false, "endCursor": null },
                            "nodes": [
                                { "id": "iss-missed-before-first-event", "createdAt": t_recovered, "updatedAt": t_recovered }
                            ]
                        }
                    }
                }))
            } else if query.contains("DispatchCatchUpComments") {
                Json(json!({ "data": { "comments": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } } }))
            } else {
                Json(json!({ "data": { "projects": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } } }))
            }
        }),
    );
    let http_base = spawn_http_mock(http_router).await;

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("addr");
    let ws_server = tokio::spawn(async move {
        for conn in 1..=2 {
            let (stream, _) = ws_listener.accept().await.expect("accept");
            let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
                .await
                .expect("upgrade");
            let _ = ws.next().await;
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();
            let _ = ws.next().await;

            if conn == 1 {
                // Drop before any event is ever sent.
                let _ = ws.close(None).await;
            } else {
                while let Some(Ok(msg)) = ws.next().await {
                    if matches!(msg, Message::Close(_)) {
                        break;
                    }
                }
            }
        }
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.http_url = format!("{http_base}/graphql");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.backoff = BackoffPolicy {
        initial: Duration::from_millis(15),
        max: Duration::from_millis(40),
        multiplier: 2.0,
        jitter_ratio: 0.0,
    };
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
                    "sub-1",
                    "subscription { issueUpdated { id updatedAt } }",
                )],
                event_tx,
                cmd_rx,
                None,
                Some(http_client),
                Some(2),
            )
            .await
            .expect("runner")
    });

    let evt = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("catchup after early disconnect")
        .expect("event");
    assert_eq!(evt.entity_id, "iss-missed-before-first-event");
    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let _ = runner.await.expect("join runner");
    ws_server.await.expect("join server");

    // Part 2: Exiting while catch-up is still failing exports the unrecovered floor (t_floor),
    // NOT the newer live watermark (t_live_ahead).
    let t_floor = parse_rfc3339("2026-06-01T10:00:00Z");
    let failing_http = Router::new().route(
        "/graphql",
        post(|| async { (StatusCode::SERVICE_UNAVAILABLE, "down") }),
    );
    let failing_base = spawn_http_mock(failing_http).await;
    let ws_listener2 = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr2 = ws_listener2.local_addr().expect("addr");
    let ws_server2 = tokio::spawn(async move {
        let (stream, _) = ws_listener2.accept().await.expect("accept");
        let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
            .await
            .expect("upgrade");
        let _ = ws.next().await;
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();
        let _ = ws.next().await;
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::Next {
                id: "sub-1".into(),
                payload: json!({ "data": { "issueUpdated": { "id": "iss-live-ahead", "updatedAt": t_live_ahead } } }),
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();
        while let Some(Ok(msg)) = ws.next().await {
            if matches!(msg, Message::Close(_)) {
                break;
            }
        }
    });

    let mut cfg2 =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg2.http_url = format!("{failing_base}/graphql");
    cfg2.ws_url = format!("ws://{ws_addr2}/graphql");
    cfg2.backoff = BackoffPolicy {
        initial: Duration::from_secs(10),
        max: Duration::from_secs(10),
        multiplier: 2.0,
        jitter_ratio: 0.0,
    };
    let http_client2 = LinearHttpClient::new(
        cfg2.http_url.clone(),
        cfg2.auth.clone(),
        Duration::from_secs(5),
    )
    .expect("http");
    let ws_client2 = LinearSubscriptionClient::new(cfg2).expect("ws");
    let (event_tx2, mut event_rx2) = mpsc::channel(8);
    let (cmd_tx2, cmd_rx2) = mpsc::channel(8);
    let runner2 = tokio::spawn(async move {
        ws_client2
            .run_with_reconnect(
                vec![SubscriptionOperation::new(
                    "sub-1",
                    "subscription { issueUpdated { id updatedAt } }",
                )],
                event_tx2,
                cmd_rx2,
                Some(t_floor),
                Some(http_client2),
                Some(0),
            )
            .await
            .expect("runner2")
    });

    let live_evt = tokio::time::timeout(Duration::from_secs(5), event_rx2.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(live_evt.entity_id, "iss-live-ahead");
    tokio::time::sleep(Duration::from_millis(50)).await;
    cmd_tx2.send(SessionCommand::Shutdown).await.unwrap();
    let metrics2 = runner2.await.expect("join runner2");
    ws_server2.await.expect("join server2");

    assert!(metrics2.catchup_failures >= 1);
    // Exported watermark must stay at unrecovered t_floor rather than jumping to t_live_ahead.
    assert_eq!(metrics2.resource_watermarks.issues, Some(t_floor));
    assert_eq!(metrics2.last_watermark, Some(t_floor));
}

#[tokio::test]
async fn corrupt_catchup_nodes_fail_closed_with_decode_error() {
    let router = Router::new()
        .route(
            "/missing-nodes",
            post(|| async {
                Json(json!({
                    "data": {
                        "issues": {
                            "pageInfo": { "hasNextPage": false, "endCursor": null }
                        }
                    }
                }))
            }),
        )
        .route(
            "/bad-timestamp",
            post(|| async {
                Json(json!({
                    "data": {
                        "issues": {
                            "pageInfo": { "hasNextPage": false, "endCursor": null },
                            "nodes": [
                                { "id": "iss-1", "updatedAt": "not-a-timestamp" }
                            ]
                        }
                    }
                }))
            }),
        );
    let base = spawn_http_mock(router).await;
    let since = parse_rfc3339("2026-06-01T10:00:00Z");

    let missing_client = LinearHttpClient::new(
        format!("{base}/missing-nodes"),
        LinearAuth::personal_api_key(TEST_API_KEY),
        Duration::from_secs(5),
    )
    .expect("client");
    let err = missing_client
        .fetch_catchup_since(since, 10)
        .await
        .expect_err("missing nodes must fail closed");
    assert!(matches!(err, LinearSyncError::Decode(_)));

    let bad_ts_client = LinearHttpClient::new(
        format!("{base}/bad-timestamp"),
        LinearAuth::personal_api_key(TEST_API_KEY),
        Duration::from_secs(5),
    )
    .expect("client");
    let err = bad_ts_client
        .fetch_catchup_since(since, 10)
        .await
        .expect_err("invalid updatedAt must fail closed");
    assert!(matches!(err, LinearSyncError::Decode(_)));
}

#[tokio::test]
async fn partial_catchup_delivers_healthy_sibling_resource_when_another_hits_page_cap() {
    let t_floor = parse_rfc3339("2026-06-01T10:00:00Z");
    let t_cmt = "2026-06-01T10:02:00Z";
    let comment_queries = Arc::new(AtomicUsize::new(0));
    let comment_queries_clone = Arc::clone(&comment_queries);

    let http_router = Router::new()
        .route(
            "/graphql",
            post(
                move |State(cmt_count): State<Arc<AtomicUsize>>, Json(body): Json<Value>| async move {
                    let query = body
                        .get("query")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    if query.contains("DispatchCatchUpIssues") {
                        // Always reports hasNextPage: true so max_pages = 1 fails for issues.
                        Json(json!({
                            "data": {
                                "issues": {
                                    "pageInfo": { "hasNextPage": true, "endCursor": "cur-1" },
                                    "nodes": [
                                        { "id": "iss-page-1", "createdAt": t_cmt, "updatedAt": t_cmt }
                                    ]
                                }
                            }
                        }))
                    } else if query.contains("DispatchCatchUpComments") {
                        cmt_count.fetch_add(1, Ordering::SeqCst);
                        Json(json!({
                            "data": {
                                "comments": {
                                    "pageInfo": { "hasNextPage": false, "endCursor": null },
                                    "nodes": [
                                        { "id": "cmt-healthy-sibling", "createdAt": t_cmt, "updatedAt": t_cmt }
                                    ]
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
                },
            ),
        )
        .with_state(comment_queries_clone);
    let http_base = spawn_http_mock(http_router).await;

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("addr");
    let ws_server = tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.expect("accept");
        let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
            .await
            .expect("upgrade");
        let _ = ws.next().await;
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();
        let _ = ws.next().await;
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
    cfg.catchup_max_pages_per_resource = 1;
    cfg.catchup_overlap = Duration::ZERO;
    cfg.backoff = BackoffPolicy {
        initial: Duration::from_millis(30),
        max: Duration::from_millis(60),
        multiplier: 2.0,
        jitter_ratio: 0.0,
    };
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
                    "sub-1",
                    "subscription { issueUpdated { id updatedAt } }",
                )],
                event_tx,
                cmd_rx,
                Some(t_floor),
                Some(http_client),
                Some(0),
            )
            .await
            .expect("runner")
    });

    // Healthy `comments` resource must still be delivered even though `issues` hit its page cap.
    let evt = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("sibling comment delivered")
        .expect("event");
    assert_eq!(evt.entity_id, "cmt-healthy-sibling");
    assert_eq!(evt.resource, ResourceKind::Comment);

    // Allow one retry cycle to confirm `comments` is NOT re-queried after clearing its floor.
    tokio::time::sleep(Duration::from_millis(80)).await;
    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let metrics = runner.await.expect("join runner");
    ws_server.await.expect("join server");

    assert!(metrics.catchup_failures >= 1);
    assert_eq!(comment_queries.load(Ordering::SeqCst), 1);
    // Issues retained its unrecovered floor t_floor, while comments advanced to t_cmt.
    assert_eq!(metrics.resource_watermarks.issues, Some(t_floor));
    assert_eq!(
        metrics.resource_watermarks.comments,
        Some(parse_rfc3339(t_cmt))
    );
    // Scalar watermarks must NOT advance past unrecovered issues floor t_floor.
    assert_eq!(metrics.last_watermark, Some(t_floor));
    assert_eq!(metrics.safe_resume_watermark, Some(t_floor));
}

#[tokio::test]
async fn http_client_does_not_follow_redirects() {
    let target_hits = Arc::new(AtomicUsize::new(0));
    let target_hits_clone = Arc::clone(&target_hits);

    let router = Router::new()
        .route(
            "/graphql",
            post(|| async {
                (
                    StatusCode::FOUND,
                    [(axum::http::header::LOCATION, "/redirect-target")],
                    "redirecting",
                )
            }),
        )
        .route(
            "/redirect-target",
            get(move |State(hits): State<Arc<AtomicUsize>>| async move {
                hits.fetch_add(1, Ordering::SeqCst);
                (StatusCode::OK, "should never be reached")
            }),
        )
        .with_state(target_hits_clone);
    let base = spawn_http_mock(router).await;

    let http = LinearHttpClient::new(
        format!("{base}/graphql"),
        LinearAuth::personal_api_key(TEST_API_KEY),
        Duration::from_secs(5),
    )
    .expect("client");

    let err = http
        .introspect_schema()
        .await
        .expect_err("302 redirect must not be followed");
    assert!(matches!(
        err,
        LinearSyncError::HttpStatus { status: 302, .. }
    ));
    assert_eq!(target_hits.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn stale_in_flight_catchup_does_not_clear_floor_after_in_session_resubscribe() {
    let t0 = parse_rfc3339("2026-06-01T10:00:00Z");
    let t_missed = "2026-06-01T10:02:00Z";
    let issue_calls = Arc::new(AtomicUsize::new(0));
    let call0_started = Arc::new(Notify::new());
    let resub_received = Arc::new(Notify::new());

    let http_state = (
        Arc::clone(&issue_calls),
        Arc::clone(&call0_started),
        Arc::clone(&resub_received),
    );
    let http_router = Router::new()
        .route(
            "/graphql",
            post(
                move |State((calls, started_tx, release_rx)): State<(
                    Arc<AtomicUsize>,
                    Arc<Notify>,
                    Arc<Notify>,
                )>,
                      Json(body): Json<Value>| async move {
                    let query = body
                        .get("query")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    if query.contains("DispatchCatchUpIssues") {
                        let call = calls.fetch_add(1, Ordering::SeqCst);
                        if call == 0 {
                            // Signal that generation 0 catch-up is in flight, then hold its response
                            // until after the WS mock receives the in-session resubscribe frame.
                            started_tx.notify_one();
                            release_rx.notified().await;
                            Json(json!({
                                "data": { "issues": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                            }))
                        } else {
                            // Generation 1 catch-up triggered because stale generation 0 did not clear the floor.
                            Json(json!({
                                "data": {
                                    "issues": {
                                        "pageInfo": { "hasNextPage": false, "endCursor": null },
                                        "nodes": [
                                            { "id": "iss-missed-during-stale-catchup", "createdAt": t_missed, "updatedAt": t_missed }
                                        ]
                                    }
                                }
                            }))
                        }
                    } else if query.contains("DispatchCatchUpComments") {
                        Json(json!({ "data": { "comments": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } } }))
                    } else {
                        Json(json!({ "data": { "projects": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } } }))
                    }
                },
            ),
        )
        .with_state(http_state);
    let http_base = spawn_http_mock(http_router).await;

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("addr");
    let ws_server = tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.expect("accept");
        let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
            .await
            .expect("upgrade");
        let _ = ws.next().await;
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();
        let _ = ws.next().await;

        // Wait deterministically until generation 0 HTTP catch-up is in flight, then send Complete.
        call0_started.notified().await;
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::Complete { id: "sub-1".into() })
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();

        let resub = ws.next().await.expect("resub").expect("frame");
        let resub_val: Value = serde_json::from_str(resub.to_text().unwrap()).unwrap();
        assert_eq!(resub_val["type"], "subscribe");

        // Now release generation 0 HTTP response so it completes strictly AFTER generation bumped.
        resub_received.notify_one();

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
                    "sub-1",
                    "subscription { issueUpdated { id updatedAt } }",
                )],
                event_tx,
                cmd_rx,
                Some(t0),
                Some(http_client),
                Some(0),
            )
            .await
            .expect("runner")
    });

    let evt = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("second-generation catchup must recover missed event")
        .expect("event");
    assert_eq!(evt.entity_id, "iss-missed-during-stale-catchup");

    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let _metrics = runner.await.expect("join runner");
    ws_server.await.expect("join server");
    assert!(issue_calls.load(Ordering::SeqCst) >= 2);
}

#[tokio::test]
async fn unseen_sibling_resource_uses_pre_subscribe_floor_after_other_resource_advances() {
    let t_start = Utc::now();
    let t_future_issue = t_start + chrono::Duration::seconds(60);
    let t_sibling_comment = t_start + chrono::Duration::seconds(10);
    let captured_comment_since = Arc::new(Mutex::new(Vec::<DateTime<Utc>>::new()));
    let captured_comment_since_clone = Arc::clone(&captured_comment_since);

    let http_router = Router::new()
        .route(
            "/graphql",
            post(
                move |State(sinces): State<Arc<Mutex<Vec<DateTime<Utc>>>>>,
                      Json(body): Json<Value>| async move {
                    let query = body
                        .get("query")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    let since_str = body
                        .pointer("/variables/since")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    if query.contains("DispatchCatchUpComments") {
                        sinces.lock().await.push(parse_rfc3339(since_str));
                        Json(json!({
                            "data": {
                                "comments": {
                                    "pageInfo": { "hasNextPage": false, "endCursor": null },
                                    "nodes": [
                                        {
                                            "id": "cmt-unseen-sibling",
                                            "createdAt": t_sibling_comment.to_rfc3339(),
                                            "updatedAt": t_sibling_comment.to_rfc3339()
                                        }
                                    ]
                                }
                            }
                        }))
                    } else if query.contains("DispatchCatchUpIssues") {
                        Json(json!({ "data": { "issues": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } } }))
                    } else {
                        Json(json!({ "data": { "projects": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } } }))
                    }
                },
            ),
        )
        .with_state(captured_comment_since_clone);
    let http_base = spawn_http_mock(http_router).await;

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("addr");
    let ws_server = tokio::spawn(async move {
        for conn in 1..=2 {
            let (stream, _) = ws_listener.accept().await.expect("accept");
            let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
                .await
                .expect("upgrade");
            let _ = ws.next().await;
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();
            let _ = ws.next().await;

            if conn == 1 {
                ws.send(Message::Text(
                    serde_json::to_string(&ServerMessage::Next {
                        id: "sub-1".into(),
                        payload: json!({
                            "data": {
                                "issueUpdated": {
                                    "id": "iss-future",
                                    "updatedAt": t_future_issue.to_rfc3339()
                                }
                            }
                        }),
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
        }
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.http_url = format!("{http_base}/graphql");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.catchup_overlap = Duration::ZERO;
    cfg.backoff = BackoffPolicy {
        initial: Duration::from_millis(15),
        max: Duration::from_millis(40),
        multiplier: 2.0,
        jitter_ratio: 0.0,
    };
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
                    "sub-1",
                    "subscription { issueUpdated { id updatedAt } }",
                )],
                event_tx,
                cmd_rx,
                None,
                Some(http_client),
                Some(2),
            )
            .await
            .expect("runner")
    });

    let first = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.entity_id, "iss-future");

    cmd_tx
        .send(SessionCommand::SimulateDisconnect)
        .await
        .unwrap();

    let recovered = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("unseen sibling comment recovered")
        .expect("event");
    assert_eq!(recovered.entity_id, "cmt-unseen-sibling");

    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let _metrics = runner.await.expect("join runner");
    ws_server.await.expect("join server");

    let sinces = captured_comment_since.lock().await;
    assert_eq!(sinces.len(), 1);
    assert!(
        sinces[0] < t_sibling_comment,
        "comments catch-up must use pre-subscribe floor (< {}), got {}",
        t_sibling_comment,
        sinces[0]
    );
}

#[tokio::test]
async fn clean_shutdown_exports_unseen_resource_floors_for_stop_and_resume() {
    let t_start = Utc::now();
    let t_issue_ahead = t_start + chrono::Duration::seconds(60);
    let t_comment_during_stop = t_start + chrono::Duration::seconds(15);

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
                                {
                                    "id": "cmt-during-stop-window",
                                    "createdAt": t_comment_during_stop.to_rfc3339(),
                                    "updatedAt": t_comment_during_stop.to_rfc3339()
                                }
                            ]
                        }
                    }
                }))
            } else if query.contains("DispatchCatchUpIssues") {
                Json(json!({ "data": { "issues": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } } }))
            } else {
                Json(json!({ "data": { "projects": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } } }))
            }
        }),
    );
    let http_base = spawn_http_mock(http_router).await;

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("addr");
    let ws_server = tokio::spawn(async move {
        for session in 1..=2 {
            let (stream, _) = ws_listener.accept().await.expect("accept");
            let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
                .await
                .expect("upgrade");
            let _ = ws.next().await;
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();
            let _ = ws.next().await;

            if session == 1 {
                ws.send(Message::Text(
                    serde_json::to_string(&ServerMessage::Next {
                        id: "sub-1".into(),
                        payload: json!({
                            "data": {
                                "issueUpdated": {
                                    "id": "iss-session-1",
                                    "updatedAt": t_issue_ahead.to_rfc3339()
                                }
                            }
                        }),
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

    // Session 1: starts with `None`, sees only an Issue at `t_start + 60s`, then shuts down cleanly.
    let (event_tx1, mut event_rx1) = mpsc::channel(8);
    let (cmd_tx1, cmd_rx1) = mpsc::channel(8);
    let ws_client1 = ws_client.clone();
    let http_client1 = http_client.clone();
    let runner1 = tokio::spawn(async move {
        ws_client1
            .run_with_reconnect(
                vec![SubscriptionOperation::new(
                    "sub-1",
                    "subscription { issueUpdated { id updatedAt } }",
                )],
                event_tx1,
                cmd_rx1,
                None,
                Some(http_client1),
                Some(0),
            )
            .await
            .expect("session 1")
    });

    let evt1 = tokio::time::timeout(Duration::from_secs(5), event_rx1.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(evt1.entity_id, "iss-session-1");
    cmd_tx1.send(SessionCommand::Shutdown).await.unwrap();
    let metrics1 = runner1.await.expect("join session 1");

    // Exported checkpoint must include unseen floors for comments/projects and conservative safe_resume_watermark.
    assert!(metrics1.resource_watermarks.comments.is_some());
    assert!(metrics1.resource_watermarks.projects.is_some());
    assert!(metrics1.resource_watermarks.comments.unwrap() < t_comment_during_stop);
    assert!(metrics1.safe_resume_watermark.unwrap() < t_issue_ahead);

    // Session 2: resumes directly from `metrics1.resource_watermarks` and recovers the comment updated while stopped.
    let (event_tx2, mut event_rx2) = mpsc::channel(8);
    let (cmd_tx2, cmd_rx2) = mpsc::channel(8);
    let runner2 = tokio::spawn(async move {
        ws_client
            .run_with_reconnect_watermarks(
                vec![SubscriptionOperation::new(
                    "sub-1",
                    "subscription { issueUpdated { id updatedAt } }",
                )],
                event_tx2,
                cmd_rx2,
                metrics1.resource_watermarks,
                Some(http_client),
                Some(0),
            )
            .await
            .expect("session 2")
    });

    let recovered = tokio::time::timeout(Duration::from_secs(5), event_rx2.recv())
        .await
        .expect("resumed session must recover comment from unseen floor")
        .expect("event");
    assert_eq!(recovered.entity_id, "cmt-during-stop-window");
    assert_eq!(recovered.source, EventSource::CatchUpQuery);

    cmd_tx2.send(SessionCommand::Shutdown).await.unwrap();
    let _metrics2 = runner2.await.expect("join session 2");
    ws_server.await.expect("join server");
}

#[tokio::test]
async fn catchup_anchors_unseen_floor_to_server_http_date_header_under_host_clock_skew() {
    // Simulate a server whose clock is far behind the host clock (derived relative to `Utc::now()`
    // so the simulated offset is independent of the runner's calendar date).
    let base_secs = (Utc::now() - chrono::Duration::days(2)).timestamp();
    let server_clock = DateTime::<Utc>::from_timestamp(base_secs, 0).expect("valid timestamp");
    let server_clock_after = server_clock + chrono::Duration::seconds(30);
    let ws_date_header = server_clock.format("%a, %d %b %Y %H:%M:%S GMT").to_string();
    let http_date_header = server_clock_after
        .format("%a, %d %b %Y %H:%M:%S GMT")
        .to_string();
    let seen_issue_sinces = Arc::new(Mutex::new(Vec::<DateTime<Utc>>::new()));
    let project_sweeps = Arc::new(AtomicUsize::new(0));
    let http_state: DateHeaderSweepState =
        (Arc::clone(&project_sweeps), Arc::clone(&seen_issue_sinces));

    let http_router = Router::new()
        .route(
            "/graphql",
            post(
                move |State((proj_calls, issue_sinces)): State<DateHeaderSweepState>,
                      Json(body): Json<Value>| {
                    let date_val = http_date_header.clone();
                    async move {
                        let query = body
                            .get("query")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        let since_str = body
                            .pointer("/variables/since")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        let payload = if query.contains("DispatchCatchUpIssues") {
                            issue_sinces.lock().await.push(parse_rfc3339(since_str));
                            json!({ "data": { "issues": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } } })
                        } else if query.contains("DispatchCatchUpComments") {
                            json!({ "data": { "comments": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } } })
                        } else {
                            // Emit one marker project per sweep so the test synchronizes
                            // deterministically on client-side batch completion without sleeps.
                            let sweep = proj_calls.fetch_add(1, Ordering::SeqCst) + 1;
                            let ts = (server_clock + chrono::Duration::seconds(sweep as i64))
                                .to_rfc3339();
                            json!({
                                "data": {
                                    "projects": {
                                        "pageInfo": { "hasNextPage": false, "endCursor": null },
                                        "nodes": [
                                            { "id": format!("prj-marker-{sweep}"), "createdAt": ts, "updatedAt": ts }
                                        ]
                                    }
                                }
                            })
                        };
                        ([(axum::http::header::DATE, date_val)], Json(payload))
                    }
                },
            ),
        )
        .with_state(http_state);
    let http_base = spawn_http_mock(http_router).await;

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("addr");
    let ws_server = tokio::spawn(async move {
        for conn in 1..=3 {
            let (stream, _) = ws_listener.accept().await.expect("accept");
            let ws_date = ws_date_header.clone();
            let mut ws = accept_hdr_async(stream, move |_req: &WsRequest, mut resp: WsResponse| {
                resp.headers_mut().insert(
                    "sec-websocket-protocol",
                    GRAPHQL_TRANSPORT_WS_PROTOCOL.parse().expect("header"),
                );
                resp.headers_mut()
                    .insert("date", ws_date.parse().expect("date header"));
                Ok(resp)
            })
            .await
            .expect("upgrade");
            let _ = ws.next().await;
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();
            let _ = ws.next().await;
            if conn == 1 {
                let _ = ws.close(None).await;
            } else {
                while let Some(Ok(msg)) = ws.next().await {
                    if matches!(msg, Message::Close(_)) {
                        break;
                    }
                }
            }
        }
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.http_url = format!("{http_base}/graphql");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.catchup_overlap = Duration::ZERO;
    cfg.backoff = BackoffPolicy {
        initial: Duration::from_millis(15),
        max: Duration::from_millis(40),
        multiplier: 2.0,
        jitter_ratio: 0.0,
    };
    let http_client = LinearHttpClient::new(
        cfg.http_url.clone(),
        cfg.auth.clone(),
        Duration::from_secs(5),
    )
    .expect("http");
    let ws_client = LinearSubscriptionClient::new(cfg).expect("ws");
    let (event_tx, mut event_rx) = mpsc::channel(4);
    let (cmd_tx, cmd_rx) = mpsc::channel(4);

    let runner = tokio::spawn(async move {
        ws_client
            .run_with_reconnect(
                vec![SubscriptionOperation::new(
                    "sub-1",
                    "subscription { issueUpdated { id updatedAt } }",
                )],
                event_tx,
                cmd_rx,
                None,
                Some(http_client),
                Some(3),
            )
            .await
            .expect("runner")
    });

    // Receiving marker #1 proves sweep #1 completed on the client and applied unseen floor advance.
    let m1 = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("sweep #1 marker")
        .expect("event");
    assert_eq!(m1.entity_id, "prj-marker-1");

    // Trigger a second disconnect to prove sweep #2 queries `issues` from the server-anchored
    // HTTP Date lower bound (NOT local host clock `Utc::now()`).
    cmd_tx
        .send(SessionCommand::SimulateDisconnect)
        .await
        .unwrap();
    let m2 = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("sweep #2 marker")
        .expect("event");
    assert_eq!(m2.entity_id, "prj-marker-2");

    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let metrics = runner.await.expect("join runner");
    ws_server.await.expect("join server");

    let sinces = seen_issue_sinces.lock().await;
    assert_eq!(sinces.len(), 2);
    assert_eq!(sinces[0], server_clock - chrono::Duration::seconds(1));
    assert!(
        sinces[1] >= server_clock && sinces[1] <= server_clock_after,
        "sweep #2 since ({}) must stay anchored to server HTTP Date window [{}, {}]",
        sinces[1],
        server_clock,
        server_clock_after
    );
    assert!(metrics.resource_watermarks.issues.unwrap() <= server_clock_after);
    assert!(metrics.resource_watermarks.comments.unwrap() <= server_clock_after);
}

#[tokio::test]
async fn subscribe_probe_times_out_when_outer_probe_timeout_precedes_observation_window() {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("addr");

    let srv = tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.expect("accept");
        let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
            .await
            .expect("upgrade");
        let _ = ws.next().await;
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();
        let _ping = ws.next().await.expect("ping").expect("frame");
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::Pong { payload: None })
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();

        let _sub = ws.next().await.expect("sub").expect("frame");
        let _barrier = ws.next().await.expect("barrier").expect("frame");
        // Reply with uncorrelated empty pong; with keepalive_timeout = 200ms (< 500ms
        // uncorrelated observation window), outer probe_timeout must fail instead of accepting.
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::Pong { payload: None })
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();
        while let Some(Ok(msg)) = ws.next().await {
            if matches!(msg, Message::Close(_)) {
                break;
            }
        }
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.http_url = "http://127.0.0.1:1/graphql".into();
    cfg.keepalive_timeout = Duration::from_millis(200);
    let client = LinearSubscriptionClient::new(cfg).expect("client");
    let op = SubscriptionOperation::new("probe-sub", "subscription { issueUpdated { id } }");

    let res = client
        .probe_websocket_endpoint_with_subscription(Some(&op))
        .await;
    srv.await.expect("server join");

    assert_eq!(res.subscribe_accepted, Some(false));
    assert!(
        res.subscribe_error
            .as_deref()
            .is_some_and(|e| e.contains("timed out")),
        "expected timeout error, got {:?}",
        res.subscribe_error
    );
}

#[tokio::test]
async fn overshot_local_fallback_calibrates_to_pre_outage_server_time_and_recovers_missed_update() {
    // Simulate a server whose clock is 2 days behind the local host clock (derived relative to
    // `Utc::now()` so the test does not depend on the runner's calendar date) and whose WS upgrade
    // omits HTTP `Date`, forcing a `LocalFallback` floor that overshoots the server clock.
    // An update occurs 1.15s before the catch-up response's HTTP `Date` (so ~150ms before the
    // ~1s-adjusted query-start lower bound `server_ts`). With `catchup_overlap = 0` and a 350ms
    // outage backoff before reconnect, projecting `server_ts - elapsed` must rewind
    // `pending_catchup` before `update_ts` so the `since`-honoring mock returns it on retry.
    let base_secs = (Utc::now() - chrono::Duration::days(2)).timestamp();
    let server_date = DateTime::<Utc>::from_timestamp(base_secs, 0).expect("valid timestamp");
    let update_ts = server_date - chrono::Duration::milliseconds(1_150);
    let http_date_header = server_date.format("%a, %d %b %Y %H:%M:%S GMT").to_string();
    let seen_issue_sinces = Arc::new(Mutex::new(Vec::<DateTime<Utc>>::new()));

    let http_router = Router::new()
        .route(
            "/graphql",
            post(
                move |State(issue_sinces): State<Arc<Mutex<Vec<DateTime<Utc>>>>>,
                      Json(body): Json<Value>| {
                    let date_val = http_date_header.clone();
                    async move {
                        let query = body
                            .get("query")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        let since_str = body
                            .pointer("/variables/since")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        let since = parse_rfc3339(since_str);
                        let payload = if query.contains("DispatchCatchUpIssues") {
                            issue_sinces.lock().await.push(since);
                            let nodes = if since <= update_ts {
                                vec![json!({
                                    "id": "iss-outage-missed",
                                    "createdAt": update_ts.to_rfc3339(),
                                    "updatedAt": update_ts.to_rfc3339(),
                                })]
                            } else {
                                Vec::new()
                            };
                            json!({
                                "data": {
                                    "issues": {
                                        "pageInfo": { "hasNextPage": false, "endCursor": null },
                                        "nodes": nodes
                                    }
                                }
                            })
                        } else if query.contains("DispatchCatchUpComments") {
                            json!({ "data": { "comments": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } } })
                        } else {
                            json!({ "data": { "projects": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } } })
                        };
                        ([(axum::http::header::DATE, date_val)], Json(payload))
                    }
                },
            ),
        )
        .with_state(Arc::clone(&seen_issue_sinces));
    let http_base = spawn_http_mock(http_router).await;

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("addr");
    let ws_server = tokio::spawn(async move {
        for conn in 1..=2 {
            let (stream, _) = ws_listener.accept().await.expect("accept");
            // Deliberately omit `Date` header on WS upgrade so client uses `LocalFallback`.
            let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_API_KEY))
                .await
                .expect("upgrade");
            let _ = ws.next().await;
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();
            let _ = ws.next().await;
            if conn == 1 {
                let _ = ws.close(None).await;
            } else {
                while let Some(Ok(msg)) = ws.next().await {
                    if matches!(msg, Message::Close(_)) {
                        break;
                    }
                }
            }
        }
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.http_url = format!("{http_base}/graphql");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.catchup_overlap = Duration::ZERO;
    cfg.backoff = BackoffPolicy {
        initial: Duration::from_millis(350),
        max: Duration::from_millis(400),
        multiplier: 1.0,
        jitter_ratio: 0.0,
    };
    let http_client = LinearHttpClient::new(
        cfg.http_url.clone(),
        cfg.auth.clone(),
        Duration::from_secs(5),
    )
    .expect("http");
    let ws_client = LinearSubscriptionClient::new(cfg).expect("ws");
    let (event_tx, mut event_rx) = mpsc::channel(4);
    let (cmd_tx, cmd_rx) = mpsc::channel(4);

    let runner = tokio::spawn(async move {
        ws_client
            .run_with_reconnect(
                vec![SubscriptionOperation::new(
                    "sub-1",
                    "subscription { issueUpdated { id updatedAt } }",
                )],
                event_tx,
                cmd_rx,
                None,
                Some(http_client),
                Some(2),
            )
            .await
            .expect("runner")
    });

    let recovered = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("calibrated retry must recover pre-catchup outage update")
        .expect("event");
    assert_eq!(recovered.entity_id, "iss-outage-missed");
    assert_eq!(recovered.source, EventSource::CatchUpQuery);

    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let _metrics = runner.await.expect("join runner");
    ws_server.await.expect("join server");

    let sinces = seen_issue_sinces.lock().await;
    assert_eq!(
        sinces.len(),
        2,
        "expected initial overshot sweep + 1 calibrated retry, got {:?}",
        *sinces
    );
    assert!(
        sinces[0] > update_ts + chrono::Duration::days(1),
        "sweep #1 should use overshot LocalFallback floor, got {}",
        sinces[0]
    );
    assert!(
        sinces[1] <= update_ts,
        "sweep #2 calibrated floor ({}) must rewind before pre-catchup update ({})",
        sinces[1],
        update_ts
    );
}

const TEST_OAUTH_TOKEN: &str = "lin_oauth_offline_app_actor_token_54321";
const TEST_OAUTH_HEADER: &str = "Bearer lin_oauth_offline_app_actor_token_54321";

#[tokio::test]
async fn oauth_bearer_agent_session_probe_ack_and_catchup_work_end_to_end() {
    let ack_called = Arc::new(AtomicUsize::new(0));
    let ack_called_router = Arc::clone(&ack_called);
    let agent_catchup_pages = Arc::new(AtomicUsize::new(0));
    let agent_catchup_pages_router = Arc::clone(&agent_catchup_pages);
    let session_ts = Utc::now();
    let session_ts_str = session_ts.to_rfc3339();
    let missed_ts = (session_ts + chrono::Duration::seconds(1)).to_rfc3339();
    let older_ts = (session_ts - chrono::Duration::seconds(30)).to_rfc3339();
    let session_ts_router = session_ts_str.clone();
    let missed_ts_router = missed_ts.clone();
    let older_ts_router = older_ts.clone();

    let http_router = Router::new().route(
        "/graphql",
        post(
            move |headers: HeaderMap, Json(body): Json<Value>| {
                let ack_counter = Arc::clone(&ack_called_router);
                let pages_counter = Arc::clone(&agent_catchup_pages_router);
                let s_ts = session_ts_router.clone();
                let m_ts = missed_ts_router.clone();
                let o_ts = older_ts_router.clone();
                async move {
                    assert_eq!(
                        headers.get("authorization").and_then(|v| v.to_str().ok()),
                        Some(TEST_OAUTH_HEADER)
                    );
                    let query = body
                        .get("query")
                        .and_then(Value::as_str)
                        .unwrap_or_default();
                    if query.contains("DispatchRootTypesProbe") {
                        Json(json!({
                            "data": {
                                "viewer": { "id": "app-usr-1" },
                                "__schema": {
                                    "queryType": { "name": "Query" },
                                    "mutationType": { "name": "Mutation" },
                                    "subscriptionType": { "name": "Subscription" }
                                }
                            }
                        }))
                    } else if query.contains("DispatchViewerActorProbe") {
                        Json(json!({
                            "data": { "viewer": { "id": "app-usr-1", "app": true } }
                        }))
                    } else if query.contains("DispatchRootTypeSlimFieldsProbe") {
                        assert!(
                            !query.contains("description") && !query.contains("args"),
                            "Query/Mutation introspection must stay slim to avoid complexity caps: {query}"
                        );
                        let type_name = body
                            .pointer("/variables/typeName")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        match type_name {
                            "Query" => Json(json!({
                                "data": {
                                    "__type": {
                                        "kind": "OBJECT",
                                        "name": "Query",
                                        "fields": [
                                            {
                                                "name": "agentSessions",
                                                "type": { "name": "AgentSessionConnection", "kind": "OBJECT" }
                                            }
                                        ]
                                    }
                                }
                            })),
                            "Mutation" => Json(json!({
                                "data": {
                                    "__type": {
                                        "kind": "OBJECT",
                                        "name": "Mutation",
                                        "fields": [
                                            {
                                                "name": "agentActivityCreate",
                                                "type": { "name": "AgentActivityPayload", "kind": "OBJECT" }
                                            }
                                        ]
                                    }
                                }
                            })),
                            _ => Json(json!({ "data": { "__type": null } })),
                        }
                    } else if query.contains("DispatchTypeFieldsProbe") {
                        let type_name = body
                            .pointer("/variables/typeName")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        match type_name {
                            "Subscription" => Json(json!({
                                "data": {
                                    "__type": {
                                        "kind": "OBJECT",
                                        "name": "Subscription",
                                        "fields": [
                                            {
                                                "name": "agentSessionCreated",
                                                "description": null,
                                                "args": [],
                                                "type": { "name": "AgentSession", "kind": "OBJECT" }
                                            },
                                            {
                                                "name": "agentActivityCreated",
                                                "description": null,
                                                "args": [],
                                                "type": { "name": "AgentActivity", "kind": "OBJECT" }
                                            },
                                            {
                                                "name": "agentSessionUpdated",
                                                "description": null,
                                                "args": [],
                                                "type": { "name": "AgentSession", "kind": "OBJECT" }
                                            }
                                        ]
                                    }
                                }
                            })),
                            _ => Json(json!({ "data": { "__type": null } })),
                        }
                    } else if query.contains("DispatchTypeFieldNamesProbe") {
                        let type_name = body
                            .pointer("/variables/typeName")
                            .and_then(Value::as_str)
                            .unwrap_or_default();
                        let fields = if type_name == "AgentSession" {
                            json!([{ "name": "id" }, { "name": "status" }, { "name": "issue" }])
                        } else {
                            json!([{ "name": "id" }, { "name": "ephemeral" }, { "name": "content" }])
                        };
                        Json(json!({
                            "data": { "__type": { "kind": "OBJECT", "name": type_name, "fields": fields } }
                        }))
                    } else if query.contains("DispatchAgentThoughtAck") {
                        ack_counter.fetch_add(1, Ordering::SeqCst);
                        assert_eq!(
                            body.pointer("/variables/input/agentSessionId")
                                .and_then(Value::as_str),
                            Some("as-live-1")
                        );
                        assert_eq!(
                            body.pointer("/variables/input/ephemeral")
                                .and_then(Value::as_bool),
                            Some(true)
                        );
                        assert_eq!(
                            body.pointer("/variables/input/content/type")
                                .and_then(Value::as_str),
                            Some("thought")
                        );
                        Json(json!({
                            "data": {
                                "agentActivityCreate": {
                                    "success": true,
                                    "agentActivity": {
                                        "id": "aa-ack-1",
                                        "createdAt": Utc::now().to_rfc3339(),
                                        "ephemeral": true
                                    }
                                }
                            }
                        }))
                    } else if query.contains("DispatchCatchUpAgentSessions") {
                        if query.contains("filter:")
                            || body
                                .pointer("/variables/since")
                                .is_some_and(|v| !v.is_null())
                        {
                            return Json(json!({
                                "errors": [{ "message": "Unknown argument \"filter\" on field \"Query.agentSessions\"." }]
                            }));
                        }
                        pages_counter.fetch_add(1, Ordering::SeqCst);
                        Json(json!({
                            "data": {
                                "agentSessions": {
                                    "pageInfo": { "hasNextPage": true, "endCursor": "older-page-cursor" },
                                    "nodes": [
                                        {
                                            "id": "as-missed-2",
                                            "createdAt": m_ts,
                                            "updatedAt": m_ts,
                                            "status": "pending",
                                            "issue": { "id": "iss-2" }
                                        },
                                        {
                                            "id": "as-live-1",
                                            "createdAt": s_ts,
                                            "updatedAt": s_ts,
                                            "status": "pending",
                                            "issue": { "id": "iss-1" }
                                        },
                                        {
                                            "id": "as-too-old-0",
                                            "createdAt": o_ts,
                                            "updatedAt": o_ts,
                                            "status": "complete",
                                            "issue": { "id": "iss-0" }
                                        }
                                    ]
                                }
                            }
                        }))
                    } else if query.contains("DispatchCatchUpIssues") {
                        Json(json!({
                            "data": { "issues": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                        }))
                    } else if query.contains("DispatchCatchUpComments") {
                        Json(json!({
                            "data": { "comments": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                        }))
                    } else if query.contains("DispatchCatchUpProjects") {
                        Json(json!({
                            "data": { "projects": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                        }))
                    } else {
                        Json(json!({ "data": { "__type": null } }))
                    }
                }
            },
        ),
    );
    let http_base = spawn_http_mock(http_router).await;

    // Mock WS server handling:
    // Conn 1: probe_websocket_endpoint_with_subscription
    // Conn 2..=4: probe_subscription_operations (fresh connection per field; field #2 returns Error
    //             and immediately closes the socket, verifying field #3 still succeeds cleanly)
    // Conn 5..=6: run_with_reconnect (delivers as-live-1, simulates disconnect, reconnects and
    //             triggers AgentSession catch-up)
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("ws addr");
    let session_ts_ws = session_ts_str.clone();
    let ws_server = tokio::spawn(async move {
        // Conn 1: basic websocket probe
        {
            let (stream, _) = ws_listener.accept().await.expect("accept 1");
            let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_OAUTH_HEADER))
                .await
                .expect("upgrade 1");
            let init = ws.next().await.unwrap().unwrap();
            let init_json: Value = serde_json::from_str(init.to_text().unwrap()).unwrap();
            assert_eq!(init_json["payload"]["Authorization"], TEST_OAUTH_HEADER);
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();
            let ping = ws.next().await.unwrap().unwrap();
            let ping_json: Value = serde_json::from_str(ping.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::Pong {
                    payload: ping_json.get("payload").cloned(),
                })
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();
            let _sub = ws.next().await.unwrap().unwrap();
            let barrier = ws.next().await.unwrap().unwrap();
            let barrier_json: Value = serde_json::from_str(barrier.to_text().unwrap()).unwrap();
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::Pong {
                    payload: barrier_json.get("payload").cloned(),
                })
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();
            let _complete = ws.next().await;
        }

        // Conn 2..=4: one fresh connection per probed field.
        for _ in 0..3 {
            let (stream, _) = ws_listener.accept().await.expect("accept field probe");
            let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_OAUTH_HEADER))
                .await
                .expect("upgrade field probe");
            let _init = ws.next().await.unwrap().unwrap();
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();

            let sub = ws.next().await.unwrap().unwrap();
            let sub_json: Value = serde_json::from_str(sub.to_text().unwrap()).unwrap();
            let id = sub_json["id"].as_str().unwrap().to_string();
            let barrier = ws.next().await.unwrap().unwrap();
            let barrier_json: Value = serde_json::from_str(barrier.to_text().unwrap()).unwrap();
            if id == "agent-activity-created" {
                ws.send(Message::Text(
                    serde_json::to_string(&ServerMessage::Error {
                        id,
                        payload: json!([{"message": format!("scope denied for {TEST_OAUTH_TOKEN}")}]),
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();
                let _ = ws.close(None).await;
            } else {
                ws.send(Message::Text(
                    serde_json::to_string(&ServerMessage::Pong {
                        payload: barrier_json.get("payload").cloned(),
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();
                let _complete = ws.next().await;
            }
        }

        // Conn 5..=6: watch + reconnect + AgentSession catchup
        for conn in 1..=2 {
            let (stream, _) = ws_listener.accept().await.expect("accept watch");
            let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_OAUTH_HEADER))
                .await
                .expect("upgrade watch");
            let _init = ws.next().await.unwrap().unwrap();
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();
            let _sub = ws.next().await.unwrap().unwrap();

            if conn == 1 {
                ws.send(Message::Text(
                    serde_json::to_string(&ServerMessage::Next {
                        id: "agent-session-created".into(),
                        payload: json!({
                            "data": {
                                "agentSessionCreated": {
                                    "id": "as-live-1",
                                    "createdAt": session_ts_ws,
                                    "updatedAt": session_ts_ws,
                                    "status": "pending",
                                    "issue": { "id": "iss-1" }
                                }
                            }
                        }),
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();
                while let Some(Ok(msg)) = ws.next().await {
                    if matches!(msg, Message::Close(_)) {
                        break;
                    }
                }
            } else {
                while let Some(Ok(msg)) = ws.next().await {
                    if matches!(msg, Message::Close(_)) {
                        break;
                    }
                }
            }
        }
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::oauth_bearer(TEST_OAUTH_TOKEN)).expect("cfg");
    cfg.http_url = format!("{http_base}/graphql");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.enable_agent_session_catchup = true;
    cfg.backoff = BackoffPolicy {
        initial: Duration::from_millis(50),
        max: Duration::from_millis(100),
        multiplier: 1.0,
        jitter_ratio: 0.0,
    };

    let http_client = LinearHttpClient::new(
        cfg.http_url.clone(),
        cfg.auth.clone(),
        Duration::from_secs(5),
    )
    .expect("http");
    let ws_client = LinearSubscriptionClient::new(cfg).expect("ws");

    let base_schema = http_client.introspect_schema().await.expect("base schema");
    let agent_schema = http_client
        .introspect_agent_session_schema(&base_schema)
        .await
        .expect("agent schema");
    assert_eq!(agent_schema.viewer_is_app, Some(true));
    assert_eq!(agent_schema.agent_subscription_fields.len(), 3);
    assert_eq!(agent_schema.agent_query_fields.len(), 1);
    assert_eq!(agent_schema.agent_mutation_fields.len(), 1);

    let candidate_ops = build_agent_subscription_probe_operations(&agent_schema);
    let ws_probe = ws_client
        .probe_websocket_endpoint_with_subscription(Some(&candidate_ops[0].1))
        .await;
    assert!(ws_probe.upgrade_succeeded && ws_probe.connection_ack_received);

    let agent_probes = ws_client
        .probe_subscription_operations(&candidate_ops)
        .await;
    assert_eq!(agent_probes.len(), 3);
    assert!(agent_probes[0].accepted);
    assert!(!agent_probes[1].accepted);
    assert!(
        !agent_probes[1]
            .error
            .as_deref()
            .unwrap_or_default()
            .contains(TEST_OAUTH_TOKEN)
    );
    assert!(agent_probes[2].accepted);

    let (passes_agent_gate, agent_gap) =
        evaluate_agent_session_gate(&base_schema, &agent_schema, &ws_probe, &agent_probes, None);
    assert!(passes_agent_gate, "unexpected gap: {agent_gap:?}");

    // Exercise live AgentSession delivery, immediate <2s thought ack, simulated disconnect,
    // AgentSession local-watermark descending catch-up, and boundary deduplication.
    let (event_tx, mut event_rx) = mpsc::channel(16);
    let (cmd_tx, cmd_rx) = mpsc::channel(8);
    let catchup_http = http_client.clone();
    let runner = tokio::spawn(async move {
        ws_client
            .run_with_reconnect(
                vec![candidate_ops[0].1.clone()],
                event_tx,
                cmd_rx,
                None,
                Some(catchup_http),
                Some(2),
            )
            .await
            .expect("runner")
    });

    let live_evt = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("live agent session")
        .expect("event");
    assert_eq!(live_evt.resource, ResourceKind::AgentSession);
    assert_eq!(live_evt.entity_id, "as-live-1");
    assert_eq!(live_evt.source, EventSource::Subscription);

    let mut measurement = AgentSessionLatencyMeasurement::from_event(&live_evt);
    let ack = http_client
        .create_agent_thought_activity(&live_evt.entity_id, "Ack thought", true)
        .await
        .expect("thought ack");
    measurement.record_ack_success(&ack);
    assert_eq!(ack_called.load(Ordering::SeqCst), 1);
    assert!(measurement.within_10s_sla);
    assert_eq!(measurement.ack_within_2s_target, Some(true));
    assert_eq!(measurement.ack_within_10s_sla, Some(true));

    cmd_tx
        .send(SessionCommand::SimulateDisconnect)
        .await
        .unwrap();

    let caught_up_evt = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("caught-up agent session")
        .expect("event");
    assert_eq!(caught_up_evt.resource, ResourceKind::AgentSession);
    assert_eq!(caught_up_evt.entity_id, "as-missed-2");
    assert_eq!(caught_up_evt.source, EventSource::CatchUpQuery);

    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let metrics = runner.await.expect("join runner");
    ws_server.await.expect("join ws server");
    assert_eq!(agent_catchup_pages.load(Ordering::SeqCst), 1);
    assert_eq!(metrics.subscription_events_delivered, 1);
    assert_eq!(metrics.catchup_events_delivered, 1);
    assert_eq!(metrics.duplicates_suppressed, 1);
    assert!(metrics.resource_watermarks.agent_sessions.is_some());
}

#[tokio::test]
async fn resuming_checkpoint_with_agent_session_watermark_respects_disabled_catchup_flag() {
    let agent_queries = Arc::new(AtomicUsize::new(0));
    let agent_queries_router = Arc::clone(&agent_queries);
    let core_queries = Arc::new(AtomicUsize::new(0));
    let core_queries_router = Arc::clone(&core_queries);
    let core_done = Arc::new(Notify::new());
    let core_done_router = Arc::clone(&core_done);

    let http_router = Router::new().route(
        "/graphql",
        post(move |Json(body): Json<Value>| {
            let aq = Arc::clone(&agent_queries_router);
            let cq = Arc::clone(&core_queries_router);
            let done = Arc::clone(&core_done_router);
            async move {
                let query = body
                    .get("query")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if query.contains("DispatchCatchUpAgentSessions") {
                    aq.fetch_add(1, Ordering::SeqCst);
                    return Json(json!({
                        "errors": [{ "message": "agentSessions must not be queried when disabled" }]
                    }));
                }
                let prev = cq.fetch_add(1, Ordering::SeqCst);
                if prev + 1 >= 3 {
                    done.notify_one();
                }
                if query.contains("DispatchCatchUpIssues") {
                    Json(json!({
                        "data": { "issues": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                    }))
                } else if query.contains("DispatchCatchUpComments") {
                    Json(json!({
                        "data": { "comments": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                    }))
                } else {
                    Json(json!({
                        "data": { "projects": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                    }))
                }
            }
        }),
    );
    let http_base = spawn_http_mock(http_router).await;

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("addr");
    let ws_server = tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.expect("accept");
        let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_OAUTH_HEADER))
            .await
            .expect("upgrade");
        let _ = ws.next().await;
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();
        let _ = ws.next().await;
        while let Some(Ok(msg)) = ws.next().await {
            if matches!(msg, Message::Close(_)) {
                break;
            }
        }
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::oauth_bearer(TEST_OAUTH_TOKEN)).expect("cfg");
    cfg.http_url = format!("{http_base}/graphql");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.enable_agent_session_catchup = false;

    let http_client = LinearHttpClient::new(
        cfg.http_url.clone(),
        cfg.auth.clone(),
        Duration::from_secs(5),
    )
    .expect("http");
    let ws_client = LinearSubscriptionClient::new(cfg).expect("ws");
    let (event_tx, _event_rx) = mpsc::channel(8);
    let (cmd_tx, cmd_rx) = mpsc::channel(8);

    let checkpoint = ResourceWatermarks::uniform_with_agent_sessions(Some(Utc::now()));
    let runner = tokio::spawn(async move {
        ws_client
            .run_with_reconnect_watermarks(
                vec![SubscriptionOperation::new(
                    "sub-1",
                    "subscription { issueUpdated { id updatedAt } }",
                )],
                event_tx,
                cmd_rx,
                checkpoint,
                Some(http_client),
                Some(1),
            )
            .await
            .expect("runner")
    });

    tokio::time::timeout(Duration::from_secs(5), core_done.notified())
        .await
        .expect("core catchup completed");
    tokio::time::sleep(Duration::from_millis(100)).await;
    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let metrics = runner.await.expect("join runner");
    ws_server.await.expect("join server");

    assert_eq!(agent_queries.load(Ordering::SeqCst), 0);
    assert_eq!(core_queries.load(Ordering::SeqCst), 3);
    assert_eq!(metrics.catchup_failures, 0);
}

#[tokio::test]
async fn catchup_before_live_agent_session_creation_preserves_dedupe_and_notifies_observer() {
    let session_ts = Utc::now();
    let session_ts_str = session_ts.to_rfc3339();
    let session_ts_http = session_ts_str.clone();
    let session_ts_ws = session_ts_str.clone();
    let catchup_served = Arc::new(Notify::new());
    let catchup_served_http = Arc::clone(&catchup_served);

    let http_router = Router::new().route(
        "/graphql",
        post(move |Json(body): Json<Value>| {
            let s_ts = session_ts_http.clone();
            let served = Arc::clone(&catchup_served_http);
            async move {
                let query = body
                    .get("query")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if query.contains("DispatchCatchUpAgentSessions") {
                    served.notify_one();
                    Json(json!({
                        "data": {
                            "agentSessions": {
                                "pageInfo": { "hasNextPage": false, "endCursor": null },
                                "nodes": [{
                                    "id": "as-race-1",
                                    "createdAt": s_ts,
                                    "updatedAt": s_ts,
                                    "status": "pending",
                                    "issue": { "id": "iss-race-1" }
                                }]
                            }
                        }
                    }))
                } else if query.contains("DispatchCatchUpIssues") {
                    Json(json!({
                        "data": { "issues": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                    }))
                } else if query.contains("DispatchCatchUpComments") {
                    Json(json!({
                        "data": { "comments": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                    }))
                } else {
                    Json(json!({
                        "data": { "projects": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                    }))
                }
            }
        }),
    );
    let http_base = spawn_http_mock(http_router).await;

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("addr");
    let ws_send_live = Arc::new(Notify::new());
    let ws_send_live_server = Arc::clone(&ws_send_live);
    let ws_server = tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.expect("accept");
        let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_OAUTH_HEADER))
            .await
            .expect("upgrade");
        let _ = ws.next().await;
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();
        let _ = ws.next().await;

        // Wait until the catch-up row has been delivered to the consumer, then send both
        // unrelated issue duplicates (which must NOT fill/drop the live creation observer) and
        // the matching live `agentSessionCreated` frame over WS.
        ws_send_live_server.notified().await;
        for dup_idx in 0..4 {
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::Next {
                    id: "issue-updated".into(),
                    payload: json!({
                        "data": {
                            "issueUpdated": {
                                "id": "iss-dup-flood",
                                "updatedAt": session_ts_ws,
                                "title": format!("dup-{dup_idx}")
                            }
                        }
                    }),
                })
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();
        }
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::Next {
                id: "agent-session-created".into(),
                payload: json!({
                    "data": {
                        "agentSessionCreated": {
                            "id": "as-race-1",
                            "createdAt": session_ts_ws,
                            "updatedAt": session_ts_ws,
                            "status": "pending",
                            "issue": { "id": "iss-race-1" }
                        }
                    }
                }),
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

        while let Some(Ok(msg)) = ws.next().await {
            if matches!(msg, Message::Close(_)) {
                break;
            }
        }
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::oauth_bearer(TEST_OAUTH_TOKEN)).expect("cfg");
    cfg.http_url = format!("{http_base}/graphql");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.enable_agent_session_catchup = true;

    let http_client = LinearHttpClient::new(
        cfg.http_url.clone(),
        cfg.auth.clone(),
        Duration::from_secs(5),
    )
    .expect("http");
    // Tiny capacity-1 observer proves unrelated issue duplicates never fill it and cooperative
    // reserve() preserves the suppressed live AgentSession creation under backpressure.
    let (event_tx, mut event_rx) = mpsc::channel(8);
    let (suppressed_tx, mut suppressed_rx) = mpsc::channel(1);
    let ws_client = LinearSubscriptionClient::new(cfg)
        .expect("ws")
        .with_suppressed_live_creation_observer(suppressed_tx);
    let (cmd_tx, cmd_rx) = mpsc::channel(8);

    let initial = ResourceWatermarks::uniform_with_agent_sessions(Some(
        session_ts - chrono::Duration::seconds(5),
    ));
    let runner = tokio::spawn(async move {
        ws_client
            .run_with_reconnect_watermarks(
                vec![SubscriptionOperation::new(
                    "agent-session-created",
                    "subscription { agentSessionCreated { id createdAt updatedAt status } }",
                )],
                event_tx,
                cmd_rx,
                initial,
                Some(http_client),
                Some(1),
            )
            .await
            .expect("runner")
    });

    let catchup_evt = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("catchup event")
        .expect("event");
    assert_eq!(catchup_evt.source, EventSource::CatchUpQuery);
    assert_eq!(catchup_evt.entity_id, "as-race-1");

    // Now release the matching live `agentSessionCreated` frame after catch-up already recorded it.
    ws_send_live.notify_one();

    let suppressed_live = tokio::time::timeout(Duration::from_secs(5), suppressed_rx.recv())
        .await
        .expect("suppressed live event observer notified")
        .expect("suppressed event");
    assert_eq!(suppressed_live.resource, ResourceKind::AgentSession);
    assert_eq!(suppressed_live.source, EventSource::Subscription);
    assert_eq!(suppressed_live.action, "create");
    assert_eq!(suppressed_live.entity_id, "as-race-1");

    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let metrics = runner.await.expect("join runner");
    ws_server.await.expect("join server");

    // Normal delivery received 1 catch-up AgentSession + 1 unique issue update (with 3 issue
    // duplicates + 1 live AgentSession duplicate suppressed), while the creation observer saw
    // ONLY the suppressed live AgentSession creation.
    assert_eq!(metrics.catchup_events_delivered, 1);
    assert_eq!(metrics.subscription_events_delivered, 1);
    assert_eq!(metrics.duplicates_suppressed, 4);
    let issue_evt = tokio::time::timeout(Duration::from_secs(1), event_rx.recv())
        .await
        .expect("single deduplicated issue event")
        .expect("issue event");
    assert_eq!(issue_evt.entity_id, "iss-dup-flood");
    assert!(event_rx.try_recv().is_err());
}

#[tokio::test]
async fn stale_disabled_agent_session_checkpoint_does_not_drag_core_fallback_minima() {
    let stale_agent_ts = parse_rfc3339("2025-01-01T00:00:00Z");
    let recent_issue_ts = Utc::now() - chrono::Duration::seconds(30);
    let comment_sinces = Arc::new(Mutex::new(Vec::<DateTime<Utc>>::new()));
    let comment_sinces_router = Arc::clone(&comment_sinces);
    let comment_queried = Arc::new(Notify::new());
    let comment_queried_router = Arc::clone(&comment_queried);

    let http_router = Router::new().route(
        "/graphql",
        post(move |Json(body): Json<Value>| {
            let sinces = Arc::clone(&comment_sinces_router);
            let notified = Arc::clone(&comment_queried_router);
            async move {
                let query = body
                    .get("query")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if query.contains("DispatchCatchUpComments") {
                    if let Some(since_str) = body.pointer("/variables/since").and_then(Value::as_str)
                    {
                        sinces.lock().await.push(parse_rfc3339(since_str));
                        notified.notify_one();
                    }
                    Json(json!({
                        "data": { "comments": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                    }))
                } else if query.contains("DispatchCatchUpIssues") {
                    Json(json!({
                        "data": { "issues": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                    }))
                } else {
                    Json(json!({
                        "data": { "projects": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                    }))
                }
            }
        }),
    );
    let http_base = spawn_http_mock(http_router).await;

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("addr");
    let ws_server = tokio::spawn(async move {
        for conn in 1..=2 {
            let (stream, _) = ws_listener.accept().await.expect("accept");
            let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_OAUTH_HEADER))
                .await
                .expect("upgrade");
            let _ = ws.next().await;
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();
            let _ = ws.next().await;
            if conn == 1 {
                let _ = ws.close(None).await;
            } else {
                while let Some(Ok(msg)) = ws.next().await {
                    if matches!(msg, Message::Close(_)) {
                        break;
                    }
                }
            }
        }
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::oauth_bearer(TEST_OAUTH_TOKEN)).expect("cfg");
    cfg.http_url = format!("{http_base}/graphql");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.enable_agent_session_catchup = false;
    cfg.catchup_overlap = Duration::ZERO;
    cfg.backoff = BackoffPolicy {
        initial: Duration::from_millis(50),
        max: Duration::from_millis(100),
        multiplier: 1.0,
        jitter_ratio: 0.0,
    };

    let http_client = LinearHttpClient::new(
        cfg.http_url.clone(),
        cfg.auth.clone(),
        Duration::from_secs(5),
    )
    .expect("http");
    let ws_client = LinearSubscriptionClient::new(cfg).expect("ws");
    let (event_tx, _event_rx) = mpsc::channel(8);
    let (cmd_tx, cmd_rx) = mpsc::channel(8);

    // Stale disabled `agent_sessions` checkpoint + recent `issues` watermark + unset `comments`.
    let initial = ResourceWatermarks {
        issues: Some(recent_issue_ts),
        comments: None,
        projects: None,
        agent_sessions: Some(stale_agent_ts),
    };
    let runner = tokio::spawn(async move {
        ws_client
            .run_with_reconnect_watermarks(
                vec![SubscriptionOperation::new(
                    "sub-1",
                    "subscription { issueUpdated { id updatedAt } }",
                )],
                event_tx,
                cmd_rx,
                initial,
                Some(http_client),
                Some(2),
            )
            .await
            .expect("runner")
    });

    tokio::time::timeout(Duration::from_secs(5), comment_queried.notified())
        .await
        .expect("reconnect comment catch-up ran");
    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let metrics = runner.await.expect("join runner");
    ws_server.await.expect("join server");

    let recorded = comment_sinces.lock().await;
    assert!(!recorded.is_empty());
    assert!(
        recorded[0] >= recent_issue_ts - chrono::Duration::seconds(120),
        "quiet core resource fallback ({}) must not be pulled back to stale disabled agent checkpoint ({})",
        recorded[0],
        stale_agent_ts
    );
    // Exported scalar `safe_resume_watermark` preserves the documented `resource_watermarks.overall_min()`
    // contract (including any preserved agent_sessions checkpoint) while core reconnect catch-up
    // ignored the disabled stale agent checkpoint above.
    assert_eq!(
        metrics.safe_resume_watermark,
        metrics.resource_watermarks.overall_min()
    );
    assert_eq!(
        metrics.resource_watermarks.agent_sessions,
        Some(stale_agent_ts)
    );
}

#[tokio::test]
async fn scalar_run_with_reconnect_includes_agent_sessions_when_catchup_enabled() {
    let initial_watermark = Utc::now() - chrono::Duration::seconds(30);
    let recovered_ts = (initial_watermark + chrono::Duration::seconds(5)).to_rfc3339();
    let recovered_ts_http = recovered_ts.clone();
    let agent_queries = Arc::new(AtomicUsize::new(0));
    let agent_queries_http = Arc::clone(&agent_queries);

    let http_router = Router::new().route(
        "/graphql",
        post(move |Json(body): Json<Value>| {
            let r_ts = recovered_ts_http.clone();
            let aq = Arc::clone(&agent_queries_http);
            async move {
                let query = body
                    .get("query")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if query.contains("DispatchCatchUpAgentSessions") {
                    aq.fetch_add(1, Ordering::SeqCst);
                    Json(json!({
                        "data": {
                            "agentSessions": {
                                "pageInfo": { "hasNextPage": false, "endCursor": null },
                                "nodes": [{
                                    "id": "as-scalar-resume-1",
                                    "createdAt": r_ts,
                                    "updatedAt": r_ts,
                                    "status": "pending",
                                    "issue": { "id": "iss-scalar-1" }
                                }]
                            }
                        }
                    }))
                } else if query.contains("DispatchCatchUpIssues") {
                    Json(json!({
                        "data": { "issues": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                    }))
                } else if query.contains("DispatchCatchUpComments") {
                    Json(json!({
                        "data": { "comments": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                    }))
                } else {
                    Json(json!({
                        "data": { "projects": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                    }))
                }
            }
        }),
    );
    let http_base = spawn_http_mock(http_router).await;

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("addr");
    let ws_server = tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.expect("accept");
        let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_OAUTH_HEADER))
            .await
            .expect("upgrade");
        let _ = ws.next().await;
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();
        let _ = ws.next().await;
        while let Some(Ok(msg)) = ws.next().await {
            if matches!(msg, Message::Close(_)) {
                break;
            }
        }
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::oauth_bearer(TEST_OAUTH_TOKEN)).expect("cfg");
    cfg.http_url = format!("{http_base}/graphql");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.enable_agent_session_catchup = true;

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
                    "agent-session-created",
                    "subscription { agentSessionCreated { id createdAt updatedAt status } }",
                )],
                event_tx,
                cmd_rx,
                Some(initial_watermark),
                Some(http_client),
                Some(1),
            )
            .await
            .expect("runner")
    });

    let recovered = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("initial scalar resume must recover AgentSession")
        .expect("event");
    assert_eq!(recovered.resource, ResourceKind::AgentSession);
    assert_eq!(recovered.entity_id, "as-scalar-resume-1");
    assert_eq!(recovered.source, EventSource::CatchUpQuery);

    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let metrics = runner.await.expect("join runner");
    ws_server.await.expect("join server");
    assert_eq!(agent_queries.load(Ordering::SeqCst), 1);
    assert_eq!(metrics.catchup_events_delivered, 1);
}

#[tokio::test]
async fn stalled_suppressed_creation_observer_sheds_without_disconnecting_primary_streams() {
    let base_ts = Utc::now();
    let base_ts_str = base_ts.to_rfc3339();
    let base_ts_http = base_ts_str.clone();
    let base_ts_ws = base_ts_str.clone();

    // Serve 1030 distinct AgentSessions over catch-up (5 pages of 250 + 1 page of 30? Keep it
    // single-page via 1030 nodes returned from mock) so their subsequent live creations are
    // genuinely distinct catch-up-first sessions rather than same-source replays.
    let http_router = Router::new().route(
        "/graphql",
        post(move |Json(body): Json<Value>| {
            let ts = base_ts_http.clone();
            async move {
                let query = body
                    .get("query")
                    .and_then(Value::as_str)
                    .unwrap_or_default();
                if query.contains("DispatchCatchUpAgentSessions") {
                    let nodes: Vec<Value> = (0..1_030)
                        .map(|idx| {
                            json!({
                                "id": format!("as-distinct-{idx}"),
                                "createdAt": ts,
                                "updatedAt": ts,
                                "status": "pending"
                            })
                        })
                        .collect();
                    Json(json!({
                        "data": {
                            "agentSessions": {
                                "pageInfo": { "hasNextPage": false, "endCursor": null },
                                "nodes": nodes
                            }
                        }
                    }))
                } else if query.contains("DispatchCatchUpIssues") {
                    Json(json!({
                        "data": { "issues": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                    }))
                } else if query.contains("DispatchCatchUpComments") {
                    Json(json!({
                        "data": { "comments": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                    }))
                } else {
                    Json(json!({
                        "data": { "projects": { "pageInfo": { "hasNextPage": false, "endCursor": null }, "nodes": [] } }
                    }))
                }
            }
        }),
    );
    let http_base = spawn_http_mock(http_router).await;

    // Also verify `probe_catchup_windows` fails closed on empty watermarks.
    let probe_http = LinearHttpClient::new(
        format!("{http_base}/graphql"),
        LinearAuth::oauth_bearer(TEST_OAUTH_TOKEN),
        Duration::from_secs(5),
    )
    .expect("http");
    let empty_probe = probe_http
        .probe_catchup_windows(&ResourceWatermarks::default(), 10)
        .await;
    assert!(!empty_probe.succeeded);
    assert!(empty_probe.error.is_some());

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("addr");
    let release_live = Arc::new(Notify::new());
    let release_live_ws = Arc::clone(&release_live);
    let ws_server = tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.expect("accept");
        let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_OAUTH_HEADER))
            .await
            .expect("upgrade");
        let _ = ws.next().await;
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();
        let _ = ws.next().await;

        release_live_ws.notified().await;

        // First send one unique live session + 50 same-source replays (must NOT enter observer).
        for _ in 0..51 {
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::Next {
                    id: "agent-session-created".into(),
                    payload: json!({
                        "data": {
                            "agentSessionCreated": {
                                "id": "as-same-source-replay",
                                "createdAt": base_ts_ws,
                                "updatedAt": base_ts_ws,
                                "status": "pending"
                            }
                        }
                    }),
                })
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();
        }

        // Now send 1030 distinct catch-up-first live creations to overflow the 1024-slot
        // observer forwarder while the observer is stalled, plus duplicate replays of a shed
        // session (must NOT double-count), followed by a healthy Issue update that must still
        // arrive on the same WebSocket connection.
        for idx in 0..1_030 {
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::Next {
                    id: "agent-session-created".into(),
                    payload: json!({
                        "data": {
                            "agentSessionCreated": {
                                "id": format!("as-distinct-{idx}"),
                                "createdAt": base_ts_ws,
                                "updatedAt": base_ts_ws,
                                "status": "pending"
                            }
                        }
                    }),
                })
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();
        }
        // Replays of an already-shed session must not double-count `suppressed_observer_dropped`.
        for _ in 0..5 {
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::Next {
                    id: "agent-session-created".into(),
                    payload: json!({
                        "data": {
                            "agentSessionCreated": {
                                "id": "as-distinct-1029",
                                "createdAt": base_ts_ws,
                                "updatedAt": base_ts_ws,
                                "status": "pending"
                            }
                        }
                    }),
                })
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();
        }
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::Next {
                id: "issue-updated".into(),
                payload: json!({
                    "data": {
                        "issueUpdated": {
                            "id": "iss-healthy-after-overflow",
                            "updatedAt": base_ts_ws
                        }
                    }
                }),
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

        while let Some(Ok(msg)) = ws.next().await {
            if matches!(msg, Message::Close(_)) {
                break;
            }
        }
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::oauth_bearer(TEST_OAUTH_TOKEN)).expect("cfg");
    cfg.http_url = format!("{http_base}/graphql");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.enable_agent_session_catchup = true;
    cfg.handshake_timeout = Duration::from_millis(200);
    cfg.keepalive_timeout = Duration::from_millis(200);

    // Observer receiver is intentionally kept open and never polled to simulate a stalled observer.
    let (observer_tx, mut stalled_observer_rx) = mpsc::channel(1);
    let ws_client = LinearSubscriptionClient::new(cfg)
        .expect("ws")
        .with_suppressed_live_creation_observer(observer_tx);
    let (event_tx, mut event_rx) = mpsc::channel(2_048);
    let (cmd_tx, cmd_rx) = mpsc::channel(8);

    let runner = tokio::spawn(async move {
        ws_client
            .run_with_reconnect(
                vec![SubscriptionOperation::new(
                    "agent-session-created",
                    "subscription { agentSessionCreated { id createdAt updatedAt status } }",
                )],
                event_tx,
                cmd_rx,
                Some(base_ts - chrono::Duration::seconds(5)),
                Some(probe_http),
                Some(1),
            )
            .await
            .expect("runner")
    });

    // Drain all 1030 catch-up AgentSessions before releasing live frames.
    for _ in 0..1_030 {
        let evt = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
            .await
            .expect("catchup agent session")
            .expect("event");
        assert_eq!(evt.source, EventSource::CatchUpQuery);
    }
    release_live.notify_one();

    let first_live = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("unique live session")
        .expect("event");
    assert_eq!(first_live.entity_id, "as-same-source-replay");

    let healthy_issue = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("healthy primary issue event must arrive without disconnect")
        .expect("event");
    assert_eq!(healthy_issue.entity_id, "iss-healthy-after-overflow");

    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let metrics = runner.await.expect("join runner");
    ws_server.await.expect("join server");
    assert_eq!(metrics.connections_established, 1);
    assert_eq!(metrics.reconnect_attempts, 0);

    // Drain any notifications that fit into the stalled capacity-1 observer before shutdown abort:
    // none may be the same-source replay, and delivered + dropped must exactly equal the 1,030
    // distinct catch-up-first live creations (proving both replay filtering and drain-abort drop
    // accounting).
    let mut delivered_to_observer: u64 = 0;
    while let Ok(evt) = stalled_observer_rx.try_recv() {
        assert_ne!(
            evt.entity_id, "as-same-source-replay",
            "same-source replay must never enter the suppressed-creation observer"
        );
        assert!(evt.entity_id.starts_with("as-distinct-"));
        delivered_to_observer += 1;
    }
    assert!(delivered_to_observer <= 1);
    assert_eq!(
        delivered_to_observer + metrics.suppressed_observer_dropped,
        1_030,
        "delivered + dropped must equal the 1,030 distinct catch-up-first live creations"
    );
}

#[tokio::test]
async fn shutdown_drain_counts_buffered_undelivered_and_cancellation_aborts_forwarder() {
    let base_ts = Utc::now();
    let base_ts_str = base_ts.to_rfc3339();
    let base_ts_http = base_ts_str.clone();
    let base_ts_ws = base_ts_str.clone();

    let app = Router::new().route(
        "/graphql",
        post(move |Json(body): Json<Value>| {
            let ts = base_ts_http.clone();
            async move {
                let query = body.get("query").and_then(Value::as_str).unwrap_or("");
                if query.contains("agentSessions(") {
                    let nodes: Vec<Value> = (0..5)
                        .map(|idx| {
                            json!({
                                "id": format!("as-buf-{idx}"),
                                "createdAt": ts,
                                "updatedAt": ts,
                                "status": "pending"
                            })
                        })
                        .collect();
                    Json(json!({
                        "data": {
                            "agentSessions": {
                                "nodes": nodes,
                                "pageInfo": { "hasNextPage": false, "endCursor": null }
                            }
                        }
                    }))
                } else {
                    Json(json!({
                        "data": {
                            "issues": { "nodes": [], "pageInfo": { "hasNextPage": false, "endCursor": null } },
                            "comments": { "nodes": [], "pageInfo": { "hasNextPage": false, "endCursor": null } },
                            "projects": { "nodes": [], "pageInfo": { "hasNextPage": false, "endCursor": null } }
                        }
                    }))
                }
            }
        }),
    );
    let http_base = spawn_http_mock(app).await;

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("addr");
    let release_live = Arc::new(Notify::new());
    let release_live_ws = Arc::clone(&release_live);
    let ws_server = tokio::spawn(async move {
        for _ in 0..2 {
            let (stream, _) = ws_listener.accept().await.expect("accept");
            let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_OAUTH_HEADER))
                .await
                .expect("upgrade");
            let _ = ws.next().await;
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                    .unwrap()
                    .into(),
            ))
            .await
            .unwrap();
            let _ = ws.next().await;

            release_live_ws.notified().await;
            for idx in 0..5 {
                ws.send(Message::Text(
                    serde_json::to_string(&ServerMessage::Next {
                        id: "agent-session-created".into(),
                        payload: json!({
                            "data": {
                                "agentSessionCreated": {
                                    "id": format!("as-buf-{idx}"),
                                    "createdAt": base_ts_ws,
                                    "updatedAt": base_ts_ws,
                                    "status": "pending"
                                }
                            }
                        }),
                    })
                    .unwrap()
                    .into(),
                ))
                .await
                .unwrap();
            }
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::Next {
                    id: "issue-updated".into(),
                    payload: json!({
                        "data": {
                            "issueUpdated": {
                                "id": "iss-sentinel",
                                "updatedAt": base_ts_ws
                            }
                        }
                    }),
                })
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();

            while let Some(Ok(msg)) = ws.next().await {
                if matches!(msg, Message::Close(_)) {
                    break;
                }
            }
        }
    });

    // Run 1: Shutdown timeout with <= 1024 buffered items (5 distinct sessions, capacity-1 stalled
    // observer) must count undelivered notifications aborted on timeout in
    // `suppressed_observer_dropped`.
    let http_client = LinearHttpClient::new(
        format!("{http_base}/graphql"),
        LinearAuth::oauth_bearer(TEST_OAUTH_TOKEN),
        Duration::from_secs(5),
    )
    .expect("http");
    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::oauth_bearer(TEST_OAUTH_TOKEN)).expect("cfg");
    cfg.http_url = format!("{http_base}/graphql");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.enable_agent_session_catchup = true;
    cfg.handshake_timeout = Duration::from_millis(120);
    cfg.keepalive_timeout = Duration::from_millis(120);

    let (observer_tx, mut observer_rx) = mpsc::channel(1);
    let ws_client = LinearSubscriptionClient::new(cfg.clone())
        .expect("ws")
        .with_suppressed_live_creation_observer(observer_tx);
    let (event_tx, mut event_rx) = mpsc::channel(32);
    let (cmd_tx, cmd_rx) = mpsc::channel(8);
    let runner = tokio::spawn(async move {
        ws_client
            .run_with_reconnect(
                vec![SubscriptionOperation::new(
                    "agent-session-created",
                    "subscription { agentSessionCreated { id createdAt updatedAt status } }",
                )],
                event_tx,
                cmd_rx,
                Some(base_ts - chrono::Duration::seconds(5)),
                Some(http_client.clone()),
                Some(1),
            )
            .await
            .expect("runner")
    });
    for _ in 0..5 {
        let evt = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
            .await
            .expect("catchup")
            .expect("event");
        assert_eq!(evt.source, EventSource::CatchUpQuery);
    }
    release_live.notify_one();
    let sentinel = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("sentinel")
        .expect("event");
    assert_eq!(sentinel.entity_id, "iss-sentinel");
    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let metrics = runner.await.expect("join runner");
    let mut delivered: u64 = 0;
    while observer_rx.try_recv().is_ok() {
        delivered += 1;
    }
    assert!(delivered <= 1);
    assert_eq!(delivered + metrics.suppressed_observer_dropped, 5);
    assert!(metrics.suppressed_observer_dropped >= 4);

    // Run 2: Dropping/cancelling the runner future during the shutdown drain window (long
    // `io_timeout`) must abort the forwarder via `AbortOnDrop` instead of detaching it,
    // releasing its `observer_tx` clone promptly.
    cfg.handshake_timeout = Duration::from_secs(10);
    cfg.keepalive_timeout = Duration::from_secs(10);
    let http_client2 = LinearHttpClient::new(
        format!("{http_base}/graphql"),
        LinearAuth::oauth_bearer(TEST_OAUTH_TOKEN),
        Duration::from_secs(5),
    )
    .expect("http2");
    let (observer_tx2, mut observer_rx2) = mpsc::channel(1);
    let ws_client2 = LinearSubscriptionClient::new(cfg)
        .expect("ws2")
        .with_suppressed_live_creation_observer(observer_tx2);
    let (event_tx2, mut event_rx2) = mpsc::channel(32);
    let (cmd_tx2, cmd_rx2) = mpsc::channel(8);
    let runner2 = tokio::spawn(async move {
        let _ = ws_client2
            .run_with_reconnect(
                vec![SubscriptionOperation::new(
                    "agent-session-created",
                    "subscription { agentSessionCreated { id createdAt updatedAt status } }",
                )],
                event_tx2,
                cmd_rx2,
                Some(base_ts - chrono::Duration::seconds(5)),
                Some(http_client2),
                Some(1),
            )
            .await;
    });
    for _ in 0..5 {
        let _ = tokio::time::timeout(Duration::from_secs(5), event_rx2.recv())
            .await
            .expect("catchup2")
            .expect("event2");
    }
    release_live.notify_one();
    let sentinel2 = tokio::time::timeout(Duration::from_secs(5), event_rx2.recv())
        .await
        .expect("sentinel2")
        .expect("event2");
    assert_eq!(sentinel2.entity_id, "iss-sentinel");

    // Trigger shutdown so the runner enters the 10s shutdown drain select!, then abort it.
    cmd_tx2.send(SessionCommand::Shutdown).await.unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    runner2.abort();
    let _ = runner2.await;

    // Drain at most 1 buffered item; channel must close immediately once the forwarder aborts.
    let closed_promptly = tokio::time::timeout(Duration::from_secs(1), async {
        while observer_rx2.recv().await.is_some() {}
    })
    .await;
    assert!(
        closed_promptly.is_ok(),
        "forwarder task must abort on cancellation during shutdown drain and drop its observer sender"
    );
    ws_server.await.expect("join server");
}

#[tokio::test]
async fn early_closed_observer_counts_all_subsequent_distinct_suppressed_creations() {
    let base_ts = Utc::now();
    let base_ts_str = base_ts.to_rfc3339();
    let base_ts_http = base_ts_str.clone();
    let base_ts_ws = base_ts_str.clone();

    let app = Router::new().route(
        "/graphql",
        post(move |Json(body): Json<Value>| {
            let ts = base_ts_http.clone();
            async move {
                let query = body.get("query").and_then(Value::as_str).unwrap_or("");
                if query.contains("agentSessions(") {
                    let nodes: Vec<Value> = (0..3)
                        .map(|idx| {
                            json!({
                                "id": format!("as-closed-{idx}"),
                                "createdAt": ts,
                                "updatedAt": ts,
                                "status": "pending"
                            })
                        })
                        .collect();
                    Json(json!({
                        "data": {
                            "agentSessions": {
                                "nodes": nodes,
                                "pageInfo": { "hasNextPage": false, "endCursor": null }
                            }
                        }
                    }))
                } else {
                    Json(json!({
                        "data": {
                            "issues": { "nodes": [], "pageInfo": { "hasNextPage": false, "endCursor": null } },
                            "comments": { "nodes": [], "pageInfo": { "hasNextPage": false, "endCursor": null } },
                            "projects": { "nodes": [], "pageInfo": { "hasNextPage": false, "endCursor": null } }
                        }
                    }))
                }
            }
        }),
    );
    let http_base = spawn_http_mock(app).await;

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("addr");
    let release_live = Arc::new(Notify::new());
    let release_live_ws = Arc::clone(&release_live);
    let ws_server = tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.expect("accept");
        let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_OAUTH_HEADER))
            .await
            .expect("upgrade");
        let _ = ws.next().await;
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();
        let _ = ws.next().await;

        release_live_ws.notified().await;
        // Send 3 distinct catch-up-first live creations plus 2 duplicate replays after observer
        // closure (hitting `TrySendError::Closed` then `None`), plus a live-first creation and 2
        // same-source replays after closure (exercising `observer_configured` on the `is_new`
        // branch so replays are never miscounted as dropped).
        for id in [
            "as-closed-0",
            "as-closed-1",
            "as-closed-1",
            "as-closed-2",
            "as-closed-2",
            "as-live-after-close",
            "as-live-after-close",
            "as-live-after-close",
        ] {
            ws.send(Message::Text(
                serde_json::to_string(&ServerMessage::Next {
                    id: "agent-session-created".into(),
                    payload: json!({
                        "data": {
                            "agentSessionCreated": {
                                "id": id,
                                "createdAt": base_ts_ws,
                                "updatedAt": base_ts_ws,
                                "status": "pending"
                            }
                        }
                    }),
                })
                .unwrap()
                .into(),
            ))
            .await
            .unwrap();
        }
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::Next {
                id: "issue-updated".into(),
                payload: json!({
                    "data": {
                        "issueUpdated": {
                            "id": "iss-after-closed-observer",
                            "updatedAt": base_ts_ws
                        }
                    }
                }),
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

        while let Some(Ok(msg)) = ws.next().await {
            if matches!(msg, Message::Close(_)) {
                break;
            }
        }
    });

    let http_client = LinearHttpClient::new(
        format!("{http_base}/graphql"),
        LinearAuth::oauth_bearer(TEST_OAUTH_TOKEN),
        Duration::from_secs(5),
    )
    .expect("http");
    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::oauth_bearer(TEST_OAUTH_TOKEN)).expect("cfg");
    cfg.http_url = format!("{http_base}/graphql");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.enable_agent_session_catchup = true;
    cfg.handshake_timeout = Duration::from_millis(200);
    cfg.keepalive_timeout = Duration::from_millis(200);

    let (observer_tx, observer_rx) = mpsc::channel(4);
    let observer_weak = observer_tx.downgrade();
    let ws_client = LinearSubscriptionClient::new(cfg)
        .expect("ws")
        .with_suppressed_live_creation_observer(observer_tx);
    let (event_tx, mut event_rx) = mpsc::channel(32);
    let (cmd_tx, cmd_rx) = mpsc::channel(8);
    let runner = tokio::spawn(async move {
        ws_client
            .run_with_reconnect(
                vec![SubscriptionOperation::new(
                    "agent-session-created",
                    "subscription { agentSessionCreated { id createdAt updatedAt status } }",
                )],
                event_tx,
                cmd_rx,
                Some(base_ts - chrono::Duration::seconds(5)),
                Some(http_client),
                Some(1),
            )
            .await
            .expect("runner")
    });

    for _ in 0..3 {
        let evt = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
            .await
            .expect("catchup")
            .expect("event");
        assert_eq!(evt.source, EventSource::CatchUpQuery);
    }

    // Close the observer receiver early and wait deterministically for the forwarder task to exit
    // via `observer.closed()` (dropping its cloned sender so `strong_count() == 1`), ensuring the
    // first post-close catch-up-first event hits `TrySendError::Closed` and subsequent ones hit
    // the `None` arm.
    drop(observer_rx);
    tokio::time::timeout(Duration::from_secs(2), async {
        while observer_weak.strong_count() != 1 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("forwarder task must exit promptly after observer_rx is dropped");
    assert_eq!(observer_weak.strong_count(), 1);
    release_live.notify_one();

    let live_after_close = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("live_after_close")
        .expect("event");
    assert_eq!(live_after_close.entity_id, "as-live-after-close");
    assert_eq!(live_after_close.source, EventSource::Subscription);

    let sentinel = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("sentinel")
        .expect("event");
    assert_eq!(sentinel.entity_id, "iss-after-closed-observer");

    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let metrics = runner.await.expect("join runner");
    ws_server.await.expect("join server");
    assert_eq!(
        metrics.suppressed_observer_dropped, 3,
        "all 3 distinct catch-up-first creations after early observer close must be counted once each"
    );
}

#[tokio::test]
async fn descending_catchup_monotonicity_guard_rejects_ascending_and_out_of_order_pages() {
    let since = parse_rfc3339("2026-06-01T10:00:00Z");
    let older = "2026-06-01T09:00:00Z";
    let newer = "2026-06-01T10:05:00Z";
    let mid = "2026-06-01T10:02:00Z";

    // Case 1: Ascending page `[older < since, newer >= since]` must return Decode error rather
    // than silently breaking at index 0 and returning 0 events.
    let asc_router = Router::new().route(
        "/graphql",
        post(move || async move {
            Json(json!({
                "data": {
                    "agentSessions": {
                        "pageInfo": { "hasNextPage": false, "endCursor": null },
                        "nodes": [
                            { "id": "as-old", "createdAt": older, "updatedAt": older },
                            { "id": "as-new", "createdAt": newer, "updatedAt": newer }
                        ]
                    }
                }
            }))
        }),
    );
    let asc_base = spawn_http_mock(asc_router).await;
    let asc_client = LinearHttpClient::new(
        format!("{asc_base}/graphql"),
        LinearAuth::oauth_bearer(TEST_OAUTH_TOKEN),
        Duration::from_secs(5),
    )
    .expect("http");
    let windows = ResourceWatermarks {
        agent_sessions: Some(since),
        ..Default::default()
    };
    let err = asc_client
        .fetch_catchup_by_resource(&windows, 10, 5)
        .await
        .expect_err("ascending agentSessions page must fail closed with Decode error");
    assert!(
        matches!(err, LinearSyncError::Decode(ref msg) if msg.contains("violated descending")),
        "expected descending monotonicity Decode error, got {err:?}"
    );

    // Case 2: Cross-page violation (page 1 ends at `mid`, page 2 starts at `newer > mid`).
    let cross_router = Router::new().route(
        "/graphql",
        post(move |Json(body): Json<Value>| async move {
            let after = body.pointer("/variables/after").and_then(Value::as_str);
            if after.is_none() {
                Json(json!({
                    "data": {
                        "agentSessions": {
                            "pageInfo": { "hasNextPage": true, "endCursor": "page-2" },
                            "nodes": [
                                { "id": "as-mid", "createdAt": mid, "updatedAt": mid }
                            ]
                        }
                    }
                }))
            } else {
                Json(json!({
                    "data": {
                        "agentSessions": {
                            "pageInfo": { "hasNextPage": false, "endCursor": null },
                            "nodes": [
                                { "id": "as-newer-on-p2", "createdAt": newer, "updatedAt": newer }
                            ]
                        }
                    }
                }))
            }
        }),
    );
    let cross_base = spawn_http_mock(cross_router).await;
    let cross_client = LinearHttpClient::new(
        format!("{cross_base}/graphql"),
        LinearAuth::oauth_bearer(TEST_OAUTH_TOKEN),
        Duration::from_secs(5),
    )
    .expect("http");
    let err2 = cross_client
        .fetch_catchup_by_resource(&windows, 10, 5)
        .await
        .expect_err("cross-page increasing timestamp must fail closed with Decode error");
    assert!(
        matches!(err2, LinearSyncError::Decode(ref msg) if msg.contains("violated descending")),
        "expected cross-page monotonicity Decode error, got {err2:?}"
    );
}

#[tokio::test]
async fn single_rejected_subscription_is_isolated_without_tearing_down_healthy_siblings() {
    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("addr");
    let ws_server = tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.expect("accept");
        let mut ws = accept_hdr_async(stream, accept_graphql_ws_callback(TEST_OAUTH_HEADER))
            .await
            .expect("upgrade");
        let _init = ws.next().await.unwrap().unwrap();
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();
        // Expect both subscriptions (`agent-session-created` and `agent-activity-created`).
        let _sub1 = ws.next().await.unwrap().unwrap();
        let _sub2 = ws.next().await.unwrap().unwrap();

        // Reject `agent-activity-created` with ServerMessage::Error, accept its single bounded
        // in-session resubscribe and reject it again, verifying it is isolated once retries are
        // exhausted while `agent-session-created` remains healthy on the same WebSocket.
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::Error {
                id: "agent-activity-created".into(),
                payload: json!([{ "message": "Cannot query field on AgentActivity" }]),
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

        let retry_sub = ws.next().await.expect("bounded retry sub").expect("frame");
        let retry_val: Value = serde_json::from_str(retry_sub.to_text().unwrap()).unwrap();
        assert_eq!(retry_val["type"], "subscribe");
        assert_eq!(retry_val["id"], "agent-activity-created");

        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::Error {
                id: "agent-activity-created".into(),
                payload: json!([{ "message": "Cannot query field on AgentActivity" }]),
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

        // Deliver a live event on the surviving sibling subscription without any reconnect.
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::Next {
                id: "agent-session-created".into(),
                payload: json!({
                    "data": {
                        "agentSessionCreated": {
                            "id": "as-sibling-survived",
                            "createdAt": "2026-06-01T12:00:00Z",
                            "updatedAt": "2026-06-01T12:00:00Z",
                            "status": "pending"
                        }
                    }
                }),
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

        while let Some(Ok(msg)) = ws.next().await {
            if matches!(msg, Message::Close(_)) {
                break;
            }
        }
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::oauth_bearer(TEST_OAUTH_TOKEN)).expect("cfg");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    cfg.http_url = "http://127.0.0.1:1/graphql".into();
    let client = LinearSubscriptionClient::new(cfg).expect("client");
    let (event_tx, mut event_rx) = mpsc::channel(8);
    let (cmd_tx, cmd_rx) = mpsc::channel(8);

    let runner = tokio::spawn(async move {
        client
            .run_with_reconnect(
                vec![
                    SubscriptionOperation::new(
                        "agent-session-created",
                        "subscription { agentSessionCreated { id createdAt updatedAt status } }",
                    ),
                    SubscriptionOperation::new(
                        "agent-activity-created",
                        "subscription { agentActivityCreated { id createdAt ephemeral } }",
                    ),
                ],
                event_tx,
                cmd_rx,
                None,
                None,
                Some(3),
            )
            .await
            .expect("runner")
    });

    let evt = tokio::time::timeout(Duration::from_secs(5), event_rx.recv())
        .await
        .expect("surviving sibling event")
        .expect("event");
    assert_eq!(evt.entity_id, "as-sibling-survived");

    cmd_tx.send(SessionCommand::Shutdown).await.unwrap();
    let metrics = runner.await.expect("runner join");
    ws_server.await.expect("server join");

    assert_eq!(metrics.connections_established, 1);
    assert_eq!(metrics.reconnect_attempts, 0);
    assert_eq!(metrics.subscription_error_count, 2);
}

#[tokio::test]
async fn opaque_bearer_token_is_redacted_end_to_end_across_http_and_ws_errors() {
    const OPAQUE_TOKEN: &str = "eyJhbGciOiJSUzI1NiJ9.opaque_payload_42.sig_xyz/plus+eq=";
    let expected_header = format!("Bearer {OPAQUE_TOKEN}");

    let http_router = Router::new().route(
        "/graphql",
        post(move || async move {
            (
                StatusCode::UNAUTHORIZED,
                format!("rejected header Bearer\t{OPAQUE_TOKEN} and Bearer {OPAQUE_TOKEN}"),
            )
        }),
    );
    let http_base = spawn_http_mock(http_router).await;
    let http_client = LinearHttpClient::new(
        format!("{http_base}/graphql"),
        LinearAuth::oauth_bearer(OPAQUE_TOKEN),
        Duration::from_secs(5),
    )
    .expect("http");
    let http_err = http_client
        .introspect_schema()
        .await
        .expect_err("expected 401");
    let http_err_str = http_err.to_string();
    assert!(!http_err_str.contains(OPAQUE_TOKEN));
    assert!(!http_err_str.contains("opaque_payload_42"));
    assert!(!http_err_str.contains("sig_xyz"));

    let ws_listener = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr = ws_listener.local_addr().expect("addr");
    let expected_header_ws = expected_header.clone();
    let ws_server = tokio::spawn(async move {
        let (stream, _) = ws_listener.accept().await.expect("accept");
        let mut ws = accept_hdr_async(
            stream,
            accept_graphql_ws_callback(Box::leak(expected_header_ws.into_boxed_str())),
        )
        .await
        .expect("upgrade");
        let _init = ws.next().await.unwrap().unwrap();
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::ConnectionAck { payload: None })
                .unwrap()
                .into(),
        ))
        .await
        .unwrap();
        let _sub = ws.next().await.unwrap().unwrap();
        ws.send(Message::Text(
            serde_json::to_string(&ServerMessage::Error {
                id: "agent-session-created".into(),
                payload: json!([{ "message": format!("denied Bearer\t{OPAQUE_TOKEN}") }]),
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();
        let _ = ws.close(None).await;
    });

    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::oauth_bearer(OPAQUE_TOKEN)).expect("cfg");
    cfg.http_url = format!("{http_base}/graphql");
    cfg.ws_url = format!("ws://{ws_addr}/graphql");
    let ws_client = LinearSubscriptionClient::new(cfg).expect("ws");
    let probes = ws_client
        .probe_subscription_operations(&[(
            "agentSessionCreated".into(),
            SubscriptionOperation::new(
                "agent-session-created",
                "subscription { agentSessionCreated { id } }",
            ),
        )])
        .await;
    ws_server.await.expect("server join");

    assert_eq!(probes.len(), 1);
    assert!(!probes[0].accepted);
    let probe_err = probes[0].error.as_deref().unwrap_or_default();
    assert!(!probe_err.contains(OPAQUE_TOKEN));
    assert!(!probe_err.contains("opaque_payload_42"));
    assert!(probe_err.contains("[REDACTED]"));
}
