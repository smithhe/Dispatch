use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::{DateTime, Utc};
use dispatch_server::linear_subscriptions::{
    BackoffPolicy, ClientMessage, EventSource, GRAPHQL_TRANSPORT_WS_PROTOCOL, LinearAuth,
    LinearHttpClient, LinearSubscriptionClient, LinearSubscriptionConfig, ResourceKind,
    ServerMessage, SessionCommand, SubscriptionOperation,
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

    // Mock HTTP catch-up endpoint returning both the boundary event (t1, already seen over WS)
    // and the missed comment event (t2, created while disconnected).
    let captured_since = Arc::new(Mutex::new(Vec::<String>::new()));
    let captured_since_clone = Arc::clone(&captured_since);

    let http_router = Router::new()
        .route(
            "/graphql",
            post(
                |State(seen_since): State<Arc<Mutex<Vec<String>>>>,
                 headers: HeaderMap,
                 Json(body): Json<Value>| async move {
                    assert_eq!(
                        headers.get("authorization").and_then(|v| v.to_str().ok()),
                        Some(TEST_API_KEY)
                    );
                    if let Some(since) = body.pointer("/variables/since").and_then(Value::as_str) {
                        seen_since.lock().await.push(since.to_string());
                    }
                    Json(json!({
                        "data": {
                            "issues": {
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
                            },
                            "comments": {
                                "nodes": [
                                    {
                                        "id": "cmt-2",
                                        "createdAt": "2026-06-01T10:01:00Z",
                                        "updatedAt": "2026-06-01T10:01:00Z",
                                        "issue": { "id": "iss-1" }
                                    }
                                ]
                            },
                            "projects": {
                                "nodes": []
                            }
                        }
                    }))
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

    // Verify watermark catch-up queried from t1b.
    let since_values = captured_since.lock().await;
    assert_eq!(since_values.len(), 1);
    assert_eq!(parse_rfc3339(&since_values[0]), parse_rfc3339(t1b));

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
