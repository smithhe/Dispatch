use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use dispatch_core::RuntimeKind;
use dispatch_server::hosts::{HostRpcErrorCode, HostRpcRequest, HostRpcResult, TunnelFrame};
use dispatch_server::owner::providers::MODE_LOCAL_ACP;
use dispatch_server::runtime::{MockHarnessProvider, MockTurnBehavior};
use tokio::sync::{mpsc, watch};

use super::super::errors::DISCONNECTED;
use super::super::state::{HostRuntimeExecutor, TurnState};
use super::fixtures::{start_rpc, turn_request};

#[tokio::test]
async fn disconnect_during_resolution_releases_reservation() {
    use futures_util::FutureExt;

    for close_outbound in [false, true] {
        let tmp = tempfile::tempdir().unwrap();
        let provider = Arc::new(MockHarnessProvider::new(
            RuntimeKind::Codex,
            Default::default(),
        ));
        let executor = HostRuntimeExecutor::new(tmp.path().into());
        let (tx, rx) = mpsc::channel(8);
        let receiver = StdMutex::new(Some(rx));
        let disconnect = executor.clone();
        let mock = provider.clone();
        let executor = executor.with_custom_harness_factory(Arc::new(move |_| {
            // The reservation now participates in the bounded disconnect drain.
            if close_outbound {
                receiver.lock().unwrap().take();
            } else {
                assert!(
                    disconnect
                        .handle_tunnel_disconnect()
                        .now_or_never()
                        .is_none()
                );
            }
            Some(mock.clone())
        }));
        let result = executor.handle_rpc(start_rpc(), tx).await;
        assert!(matches!(
            result,
            HostRpcResult::Err {
                code: HostRpcErrorCode::Unavailable,
                retryable: true,
                ..
            }
        ));
        assert!(provider.calls().is_empty());
        assert!(executor.active_turns.lock().unwrap().is_empty());
        assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn disconnect_inside_acp_factory_fences_cache_commit() {
    let tmp = tempfile::tempdir().unwrap();
    let executor = HostRuntimeExecutor::new(tmp.path().into());
    let disconnect = executor.clone();
    let executor = executor.with_custom_harness_factory(Arc::new(move |_| {
        disconnect.begin_disconnect();
        Some(Arc::new(MockHarnessProvider::new(
            RuntimeKind::Antigravity,
            Default::default(),
        )))
    }));
    let mut req = turn_request();
    req.runtime_kind = RuntimeKind::Antigravity;
    req.mode = MODE_LOCAL_ACP.into();
    let (tx, _rx) = mpsc::channel(1);
    let result = executor
        .handle_rpc(HostRpcRequest::TurnStart { req: Box::new(req) }, tx)
        .await;
    assert!(matches!(
        result,
        HostRpcResult::Err {
            code: HostRpcErrorCode::Unavailable,
            ..
        }
    ));
    let cache = executor.cached_providers.lock().unwrap();
    assert!(cache.entries.is_empty());
    assert!(cache.epochs.is_empty());
    assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn logout_after_reservation_fences_the_unpolled_launch() {
    let tmp = tempfile::tempdir().unwrap();
    let executor =
        HostRuntimeExecutor::new(tmp.path().into()).with_custom_harness_factory(Arc::new(|_| {
            panic!("stale launch reached provider factory")
        }));
    let (tx, _rx) = mpsc::channel(1);
    let (_closed, closed_rx) = watch::channel(false);
    let rpc = executor.clone().prepare_rpc(start_rpc(), tx, closed_rx);
    executor
        .evict_agent_runtime_caches(&turn_request().agent_id)
        .await;
    assert!(matches!(
        rpc.await,
        HostRpcResult::Err {
            code: HostRpcErrorCode::Unavailable,
            ..
        }
    ));
    assert!(executor.active_turns.lock().unwrap().is_empty());
    assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 0);
}

#[test]
fn exhausted_disconnect_epoch_cannot_reopen_or_reserve_turns() {
    let tmp = tempfile::tempdir().unwrap();
    let executor = HostRuntimeExecutor::new(tmp.path().into());
    executor
        .disconnect_epoch
        .store(u64::MAX - 1, Ordering::SeqCst);
    executor.begin_disconnect();
    executor.begin_disconnect();
    assert_eq!(executor.disconnect_epoch.load(Ordering::SeqCst), u64::MAX);
    for conn_id in [u64::MAX - 1, u64::MAX] {
        assert!(matches!(
            executor.reserve_turn(&turn_request(), conn_id),
            Err(err) if err.message == DISCONNECTED
        ));
    }
    assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn buffered_start_then_close_never_reaches_provider() {
    use futures_util::{SinkExt, StreamExt};
    use tokio_tungstenite::{WebSocketStream, tungstenite::protocol::Role};

    let tmp = tempfile::tempdir().unwrap();
    let mock = Arc::new(MockHarnessProvider::new(
        RuntimeKind::Codex,
        Default::default(),
    ));
    let provider = mock.clone();
    let executor = HostRuntimeExecutor::new(tmp.path().into())
        .with_custom_harness_factory(Arc::new(move |_| Some(provider.clone())));
    let (_shutdown, mut shutdown_rx) = watch::channel(false);
    let (client, server) = tokio::io::duplex(4096);
    let client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
    let mut peer = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
    let exec = executor.clone();
    let task = tokio::spawn(async move {
        crate::run_single_connection(
            &crate::tests::tunnel_credentials(),
            &exec,
            client,
            &mut shutdown_rx,
        )
        .await
    });
    tokio::time::timeout(Duration::from_secs(2), async {
        let hello = peer.next().await.unwrap().unwrap();
        assert!(matches!(
            crate::decode_tunnel_frame(hello.to_text().unwrap()).unwrap(),
            TunnelFrame::Hello { .. }
        ));
        // Flush both frames in one write on a single-thread runtime. The dispatched
        // task cannot be polled until the reader has processed the Close.
        let request = TunnelFrame::RpcRequest {
            request_id: "late".into(),
            payload: start_rpc(),
        };
        peer.feed(crate::WsMessage::Text(
            crate::encode_tunnel_frame(&request).unwrap().into(),
        ))
        .await
        .unwrap();
        peer.send(crate::WsMessage::Close(None)).await.unwrap();
        assert!(!task.await.unwrap());
        assert_eq!(executor.next_registration_id.load(Ordering::SeqCst), 1);
        while executor.active_turn_count.load(Ordering::SeqCst) != 0 {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("reader and dispatched RPC should both exit");
    assert!(mock.calls().is_empty());
}

#[tokio::test]
async fn reader_close_fences_unpolled_and_resolving_starts_with_live_writer() {
    for before_poll in [true, false] {
        let tmp = tempfile::tempdir().unwrap();
        let (tx, _rx) = mpsc::channel(8);
        let (closed, closed_rx) = watch::channel(false);
        let mock = Arc::new(MockHarnessProvider::new(
            RuntimeKind::Codex,
            Default::default(),
        ));
        let provider = mock.clone();
        let close_during_resolution = closed.clone();
        let executor = HostRuntimeExecutor::new(tmp.path().into()).with_custom_harness_factory(
            Arc::new(move |_| {
                assert!(
                    !before_poll,
                    "closed reader must prevent provider resolution"
                );
                close_during_resolution.send_replace(true);
                Some(provider.clone())
            }),
        );
        let rpc = executor
            .clone()
            .prepare_rpc(start_rpc(), tx.clone(), closed_rx);
        if before_poll {
            closed.send_replace(true);
        }
        assert!(matches!(
            rpc.await,
            HostRpcResult::Err {
                code: HostRpcErrorCode::Unavailable,
                ..
            }
        ));
        assert!(!tx.is_closed());
        assert!(mock.calls().is_empty());
        assert!(executor.active_turns.lock().unwrap().is_empty());
    }
}

#[tokio::test]
async fn duplicate_start_cannot_replace_managed_supervisor() {
    let tmp = tempfile::tempdir().unwrap();
    let executor = HostRuntimeExecutor::new(tmp.path().into());
    let req = turn_request();
    let _guard = executor.reserve_turn(&req, 0).unwrap();
    let provider = executor.resolve_provider_for_turn(&req).await.unwrap();
    let running = TurnState::Running {
        provider,
        provider_finished: Arc::new(AtomicBool::new(false)),
    };
    executor
        .active_turns
        .lock()
        .unwrap()
        .get_mut(&req.turn_id)
        .unwrap()
        .state = running;
    let supervisor = || executor.managed_codex_agents.lock().unwrap()[&req.agent_id].clone();
    let original = supervisor();

    let mut duplicate = turn_request();
    duplicate.runtime_kind = RuntimeKind::Antigravity;
    duplicate.mode = MODE_LOCAL_ACP.into();
    let (tx, _rx) = mpsc::channel(8);
    let result = executor
        .handle_rpc(
            HostRpcRequest::TurnStart {
                req: Box::new(duplicate),
            },
            tx,
        )
        .await;
    assert!(
        matches!(result, HostRpcResult::Err { code: HostRpcErrorCode::Unavailable, message, .. } if message == "turn is already registered")
    );
    assert!(Arc::ptr_eq(&original, &supervisor()));

    executor.begin_disconnect();
    assert!(matches!(
        executor.reserve_turn(&req, 0),
        Err(err) if err.message == DISCONNECTED
    ));
}

#[tokio::test]
async fn closed_outbound_cancels_running_turn_and_releases_registration() {
    let tmp = tempfile::tempdir().unwrap();
    let provider = Arc::new(MockHarnessProvider::new(
        RuntimeKind::Codex,
        dispatch_server::runtime::HarnessCapabilities {
            supports_interrupt: true,
            ..Default::default()
        },
    ));
    provider.push_behavior(MockTurnBehavior::WaitForControl {
        initial_events: vec![],
        partial_text: "running".into(),
        max_wait: Duration::from_secs(30),
        new_handle: None,
    });
    let executor = HostRuntimeExecutor::new(tmp.path().into())
        .with_custom_harness_factory(Arc::new(move |_| Some(provider.clone())));
    let (tx, mut rx) = mpsc::channel(1);
    let exec = executor.clone();
    let task = tokio::spawn(async move { exec.handle_rpc(start_rpc(), tx).await });
    assert!(matches!(
        rx.recv().await,
        Some(TunnelFrame::TurnEvent { .. })
    ));
    drop(rx);
    let result = tokio::time::timeout(Duration::from_secs(2), task)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        result,
        HostRpcResult::Err {
            code: HostRpcErrorCode::Unavailable,
            retryable: true,
            ..
        }
    ));
    assert!(executor.active_turns.lock().unwrap().is_empty());
    assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 0);
}

#[test]
fn stale_turn_guard_does_not_remove_replacement() {
    let tmp = tempfile::tempdir().unwrap();
    let executor = HostRuntimeExecutor::new(tmp.path().into());
    let req = turn_request();
    let register = || executor.reserve_turn(&req, 0);
    let old = register().unwrap();
    assert!(register().is_err());
    executor.active_turns.lock().unwrap().remove(&req.turn_id);
    let new = register().unwrap();
    assert!(new.lease.registration.id > old.lease.registration.id);
    drop(old);
    assert!(register().is_err());
    assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 1);
    drop(new);
    assert!(executor.active_turns.lock().unwrap().is_empty());
    assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 0);
}
