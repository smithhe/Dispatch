use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use dispatch_core::RuntimeKind;
use dispatch_server::hosts::{
    HostRpcErrorCode, HostRpcRequest, HostRpcResponse, HostRpcResult, TunnelFrame,
};
use dispatch_server::owner::providers::MODE_EXTERNAL_WS;
use dispatch_server::runtime::{ChatTurnEvent, MockHarnessProvider};
use tokio::sync::{mpsc, watch};

use super::super::errors::DISCONNECTED;
use super::super::lifecycle::SHUTDOWN_TURN_GRACE_WINDOW;
use super::super::state::HostRuntimeExecutor;
use super::fixtures::{start_rpc, turn_request};

#[tokio::test]
async fn interrupt_during_provider_resolution_is_acknowledged_and_prevents_start() {
    use futures_util::FutureExt;
    let tmp = tempfile::tempdir().unwrap();
    let executor = HostRuntimeExecutor::new(tmp.path().into());
    let control = executor.clone();
    let mock = Arc::new(MockHarnessProvider::new(
        RuntimeKind::Codex,
        Default::default(),
    ));
    let provider = mock.clone();
    let (tx, _rx) = mpsc::channel(8);
    let control_tx = tx.clone();
    let executor = executor.with_custom_harness_factory(Arc::new(move |req| {
        let interrupt = HostRpcRequest::TurnInterrupt {
            session_id: req.session_id.clone(),
            turn_id: req.turn_id.clone(),
            reason: "early stop".into(),
        };
        assert!(matches!(
            control
                .handle_rpc(interrupt, control_tx.clone())
                .now_or_never(),
            Some(HostRpcResult::Ok {
                payload: HostRpcResponse::Ack
            })
        ));
        Some(provider.clone())
    }));
    assert!(matches!(
        executor.handle_rpc(start_rpc(), tx).await,
        HostRpcResult::Err {
            code: HostRpcErrorCode::Interrupted,
            message,
            ..
        } if message == "early stop"
    ));
    assert!(mock.calls().is_empty());
    assert!(executor.active_turns.lock().unwrap().is_empty());
}

#[tokio::test]
async fn reserved_start_distinguishes_interrupt_from_dropped_sender() {
    use HostRpcErrorCode::{Interrupted, Unavailable};

    for (reason, expected_code, expected_message) in [
        (Some("stop"), Interrupted, "stop"),
        (Some(""), Interrupted, "Turn interrupted before starting"),
        (None, Unavailable, DISCONNECTED),
    ] {
        let tmp = tempfile::tempdir().unwrap();
        let executor = HostRuntimeExecutor::new(tmp.path().into());
        let req = turn_request();
        let (tx, _rx) = mpsc::channel(1);
        let (_closed, closed_rx) = watch::channel(false);
        let rpc = executor.clone().prepare_rpc(start_rpc(), tx, closed_rx);
        if let Some(reason) = reason {
            executor
                .handle_turn_interrupt(0, &req.session_id, &req.turn_id, reason)
                .await;
        } else {
            executor.active_turns.lock().unwrap().remove(&req.turn_id);
        }
        let HostRpcResult::Err { code, message, .. } = rpc.await else {
            panic!("turn should not start");
        };
        assert_eq!(code, expected_code);
        assert_eq!(message, expected_message);
    }
}

#[tokio::test]
async fn interrupt_after_provider_finishes_while_events_drain() {
    use futures_util::FutureExt;

    let tmp = tempfile::tempdir().unwrap();
    let provider = Arc::new(MockHarnessProvider::new(
        RuntimeKind::Codex,
        dispatch_server::runtime::HarnessCapabilities {
            supports_interrupt: true,
            ..Default::default()
        },
    ));
    let executor = HostRuntimeExecutor::new(tmp.path().into())
        .with_custom_harness_factory(Arc::new(move |_| Some(provider.clone())));
    // The mock returns in one poll. TurnStarted fills the tunnel, leaving
    // forward_events blocked on DeltaText until we read the first frame.
    let (tx, mut rx) = mpsc::channel(1);
    let mut start = std::pin::pin!(executor.handle_rpc(start_rpc(), tx.clone()));
    assert!(start.as_mut().now_or_never().is_none());
    assert_eq!(rx.len(), 1);

    let req = turn_request();
    let interrupt = HostRpcRequest::TurnInterrupt {
        session_id: req.session_id,
        turn_id: req.turn_id,
        reason: "too late".into(),
    };
    let result = executor.handle_rpc(interrupt, tx).await;
    assert!(
        matches!(
            result,
            HostRpcResult::Err {
                code: HostRpcErrorCode::TurnNotRunning,
                ..
            }
        ),
        "unexpected interrupt result {result:?}"
    );
    rx.try_recv().unwrap();
    assert!(matches!(
        start.await,
        HostRpcResult::Ok {
            payload: HostRpcResponse::TurnCompleted { .. }
        }
    ));
    assert!(matches!(
        rx.try_recv().unwrap(),
        TunnelFrame::TurnEvent {
            event: ChatTurnEvent::DeltaText { .. },
            ..
        }
    ));
}

#[tokio::test]
async fn disconnect_delivers_codex_interrupt_after_late_start_ack() {
    exercise_codex_interrupt(false).await;
}

#[tokio::test]
async fn interrupt_during_codex_handshake_is_retried_after_registration() {
    exercise_codex_interrupt(true).await;
}

async fn exercise_codex_interrupt(during_handshake: bool) {
    use futures_util::{FutureExt, SinkExt, StreamExt};
    use serde_json::{Value, json};
    use tokio_tungstenite::tungstenite::Message;

    let tmp = tempfile::tempdir().unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let executor = HostRuntimeExecutor::new(tmp.path().into()).with_allow_insecure_local_urls(true);
    let mut req = turn_request();
    req.mode = MODE_EXTERNAL_WS.into();
    req.ws_url = Some(format!("ws://{}", listener.local_addr().unwrap()));
    let interrupt = HostRpcRequest::TurnInterrupt {
        session_id: req.session_id.clone(),
        turn_id: req.turn_id.clone(),
        reason: "stop during handshake".into(),
    };
    let (tx, _rx) = mpsc::channel(8);
    let (closed, closed_rx) = watch::channel(false);
    let start = HostRpcRequest::TurnStart { req: Box::new(req) };
    let mut rpc = tokio::spawn(executor.clone().prepare_rpc(start, tx.clone(), closed_rx));

    tokio::time::timeout(Duration::from_secs(10), async {
        let mut shutdown = std::pin::pin!(executor.shutdown());
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        loop {
            let frame = ws.next().await.unwrap().unwrap();
            let msg: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
            let result = match msg["method"].as_str().unwrap() {
                "initialize" => {
                    if during_handshake {
                        // Running is published, but Codex cannot register controls
                        // until we reply to initialize and thread/start.
                        assert!(matches!(
                            executor.handle_rpc(interrupt.clone(), tx.clone()).await,
                            HostRpcResult::Ok {
                                payload: HostRpcResponse::Ack
                            }
                        ));
                    }
                    json!({"capabilities": {}})
                }
                "initialized" => continue,
                "thread/start" => json!({"thread":{"id":"thread_late"}}),
                "turn/start" if during_handshake => json!({"turn":{"id":"turn_late"}}),
                "turn/start" => {
                    closed.send_replace(true);
                    // Withhold the remote turn ID until the entire foreground grace
                    // window expires. Only the retained turn loop can deliver interrupt.
                    let start = tokio::time::Instant::now();
                    assert!(matches!(
                        (&mut rpc).await.unwrap(),
                        HostRpcResult::Err {
                            code: HostRpcErrorCode::Unavailable,
                            ..
                        }
                    ));
                    assert!(start.elapsed() >= SHUTDOWN_TURN_GRACE_WINDOW);
                    assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 1);
                    // Shutdown must immediately join the existing delivery, without
                    // starting another foreground wait or dropping the socket.
                    assert!(shutdown.as_mut().now_or_never().is_none());
                    assert!(executor.interrupt_tasks.lock().unwrap().is_none());
                    json!({"turn":{"id":"turn_late"}})
                }
                "turn/interrupt" => {
                    assert_eq!(msg["params"]["turnId"], "turn_late");
                    assert_eq!(msg["params"]["threadId"], "thread_late");
                    if during_handshake {
                        assert_eq!(msg["params"]["reason"], "stop during handshake");
                    } else {
                        assert_eq!(msg["params"]["reason"], DISCONNECTED);
                        assert!(shutdown.as_mut().now_or_never().is_none());
                    }
                    let ack = json!({"jsonrpc":"2.0","id":msg["id"],"result":{}});
                    ws.send(Message::Text(ack.to_string().into()))
                        .await
                        .unwrap();
                    if during_handshake {
                        let stopped =
                            json!({"jsonrpc":"2.0","method":"turn/interrupted","params":{}});
                        ws.send(Message::Text(stopped.to_string().into()))
                            .await
                            .unwrap();
                        assert!(matches!(
                            (&mut rpc).await.unwrap(),
                            HostRpcResult::Err {
                                code: HostRpcErrorCode::Interrupted,
                                ..
                            }
                        ));
                    } else {
                        shutdown.await;
                    }
                    break;
                }
                other => panic!("unexpected Codex method {other}"),
            };
            let reply = json!({"jsonrpc":"2.0","id":msg["id"],"result":result});
            ws.send(Message::Text(reply.to_string().into()))
                .await
                .unwrap();
        }
        assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 0);
    })
    .await
    .expect("Codex must receive the requested interrupt");
}
