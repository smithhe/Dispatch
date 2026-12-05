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
    BackoffPolicy, CatchUpProbeResult, ClientMessage, EventSource, GRAPHQL_TRANSPORT_WS_PROTOCOL,
    IntrospectedField, LinearAuth, LinearHttpClient, LinearSubscriptionClient,
    LinearSubscriptionConfig, LinearSyncError, ResourceKind, ResourceWatermarks,
    SchemaIntrospectionReport, ServerMessage, SessionCommand, SubscriptionOperation,
    WebSocketProbeResult, evaluate_private_subscription_gate,
};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, mpsc};
use tokio_tungstenite::accept_hdr_async;
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::handshake::server::{
    ErrorResponse, Request as WsRequest, Response as WsResponse,
};
use tokio_tungstenite::tungstenite::protocol::CloseFrame;
use tokio_tungstenite::tungstenite::protocol::frame::coding::CloseCode;

type RecordedSinceLog = Arc<Mutex<Vec<(String, String)>>>;
type RetryCatchupState = (Arc<AtomicUsize>, Arc<Mutex<Vec<String>>>);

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

    // 3. Mid-session close 4429 fails fast with FatalProtocolRejection.
    let ws_listener_4429 = TcpListener::bind("127.0.0.1:0").await.expect("bind ws");
    let ws_addr_4429 = ws_listener_4429.local_addr().expect("addr");
    let srv_4429 = tokio::spawn(async move {
        let (stream, _) = ws_listener_4429.accept().await.expect("accept");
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
                code: CloseCode::Library(4429),
                reason: "Too many initialisation requests".into(),
            }))
            .await;
    });
    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key(TEST_API_KEY)).expect("cfg");
    cfg.ws_url = format!("ws://{ws_addr_4429}/graphql");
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
        .expect_err("4429 must fail fast");
    srv_4429.await.expect("join 4429");
    assert!(matches!(
        err,
        LinearSyncError::FatalProtocolRejection { code: 4429, .. }
    ));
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
        for accept_sub in [true, false] {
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

            if accept_sub {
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
            } else {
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
