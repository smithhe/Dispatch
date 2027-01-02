use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use dispatch_core::{ChatSessionId, ChatTurnId, RuntimeKind};
use dispatch_server::hosts::{HostRpcErrorCode, HostRpcResult};
use dispatch_server::runtime::{
    ChatProviderError, ChatProviderTurnRequest, ChatTurnEvent, HarnessProvider,
};
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::time::Instant;

use super::super::lifecycle::{INTERRUPT_DELIVERY_TIMEOUT, SHUTDOWN_TURN_GRACE_WINDOW};
use super::super::state::HostRuntimeExecutor;
use super::super::turns::MAX_INTERRUPT_TASKS;
use super::fixtures::{start_rpc, turn_request};

#[derive(Default)]
struct UnresponsiveProvider {
    started: Notify,
    interrupts: AtomicUsize,
    steers: AtomicUsize,
}

#[async_trait]
impl HarnessProvider for UnresponsiveProvider {
    fn runtime_kind(&self) -> RuntimeKind {
        RuntimeKind::Codex
    }

    fn descriptor(&self) -> dispatch_server::runtime::HarnessProviderDescriptor {
        unreachable!()
    }

    async fn run_turn(
        &self,
        _: ChatProviderTurnRequest,
        _: mpsc::Sender<ChatTurnEvent>,
    ) -> Result<dispatch_server::runtime::ChatProviderTurnOutput, ChatProviderError> {
        self.started.notify_one();
        std::future::pending().await
    }

    async fn steer_turn(
        &self,
        _: &ChatSessionId,
        _: &ChatTurnId,
        _: &str,
    ) -> Result<(), ChatProviderError> {
        self.steers.fetch_add(1, Ordering::SeqCst);
        Ok(())
    }

    async fn interrupt_turn(
        &self,
        _: &ChatSessionId,
        _: &ChatTurnId,
        _: &str,
    ) -> Result<(), ChatProviderError> {
        self.interrupts.fetch_add(1, Ordering::SeqCst);
        std::future::pending().await
    }
}

#[tokio::test(start_paused = true)]
async fn shutdown_waits_for_interrupts_in_admitted_rpcs() {
    use futures_util::FutureExt;

    for full in [true, false] {
        let tmp = tempfile::tempdir().unwrap();
        let executor = HostRuntimeExecutor::new(tmp.path().into());
        let spy = Arc::new(UnresponsiveProvider::default());
        let req = turn_request();
        let guard = executor.reserve_turn(&req, 0).unwrap();
        let (finish, run) = oneshot::channel();
        let mut rpc = std::pin::pin!(executor.interrupt_disconnected_turn(
            spy.clone(),
            req.session_id,
            guard,
            run
        ));
        if full {
            // On the current-thread runtime these slots stay occupied until we yield.
            let mut tasks = executor.interrupt_tasks.lock().unwrap();
            for _ in 0..MAX_INTERRUPT_TASKS {
                tasks.as_mut().unwrap().spawn(async {});
            }
            drop(tasks);
            assert!(rpc.as_mut().now_or_never().is_none());
        }
        let start = Instant::now();
        let mut shutdown = std::pin::pin!(executor.shutdown());
        assert!(
            tokio::time::timeout(
                SHUTDOWN_TURN_GRACE_WINDOW + Duration::from_secs(1),
                shutdown.as_mut()
            )
            .await
            .is_err()
        );
        assert!(executor.interrupt_tasks.lock().unwrap().is_none());
        if !full {
            // The admitted RPC only observes disconnect after shutdown took the set.
            assert!(rpc.as_mut().now_or_never().is_none());
        }
        assert_eq!(spy.interrupts.load(Ordering::SeqCst), 1);
        assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 1);
        if full {
            finish.send(()).unwrap();
            rpc.await;
            shutdown.await;
            assert!(start.elapsed() < INTERRUPT_DELIVERY_TIMEOUT);
        } else {
            shutdown.await;
            assert_eq!(start.elapsed(), INTERRUPT_DELIVERY_TIMEOUT);
            finish.send(()).unwrap();
            rpc.await;
        }
        assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test(start_paused = true)]
async fn shutdown_bounds_unacknowledged_interrupt_and_releases_turn() {
    assert_shutdown_interrupt_deadline(false).await;
    assert_shutdown_interrupt_deadline(true).await;
}

async fn assert_shutdown_interrupt_deadline(disconnect_first: bool) {
    let tmp = tempfile::tempdir().unwrap();
    let spy = Arc::new(UnresponsiveProvider::default());
    let provider = spy.clone();
    let executor = HostRuntimeExecutor::new(tmp.path().into())
        .with_custom_harness_factory(Arc::new(move |_| Some(provider.clone())));
    let (tx, _rx) = mpsc::channel(8);
    let (_closed, closed_rx) = watch::channel(false);
    let rpc = tokio::spawn(executor.clone().prepare_rpc(start_rpc(), tx, closed_rx));
    spy.started.notified().await;

    let start = Instant::now();
    if disconnect_first {
        executor.handle_tunnel_disconnect().await;
        assert_eq!(start.elapsed(), SHUTDOWN_TURN_GRACE_WINDOW);
    }
    executor.shutdown().await;
    assert_eq!(start.elapsed(), INTERRUPT_DELIVERY_TIMEOUT);
    assert_eq!(spy.interrupts.load(Ordering::SeqCst), 1);
    assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 0);
    assert!(executor.active_turns.lock().unwrap().is_empty());
    assert!(matches!(
        rpc.await.unwrap(),
        HostRpcResult::Err {
            code: HostRpcErrorCode::Unavailable,
            ..
        }
    ));
}

#[tokio::test(start_paused = true)]
async fn stale_controls_cannot_reach_new_connection_and_ignored_interrupt_is_bounded() {
    let tmp = tempfile::tempdir().unwrap();
    let spy = Arc::new(UnresponsiveProvider::default());
    let provider = spy.clone();
    let executor = HostRuntimeExecutor::new(tmp.path().into())
        .with_custom_harness_factory(Arc::new(move |_| Some(provider.clone())));
    let req = turn_request();
    let old_id = executor.disconnect_epoch.load(Ordering::SeqCst);
    executor.handle_tunnel_disconnect().await;
    let (tx, _rx) = mpsc::channel(8);
    let (closed, closed_rx) = watch::channel(false);
    let task = tokio::spawn(executor.clone().prepare_rpc(start_rpc(), tx, closed_rx));
    spy.started.notified().await;

    // Simulate an old RPC that passed admission but was delayed before map lookup.
    for result in [
        executor
            .handle_turn_steer(old_id, &req.session_id, &req.turn_id, "stale")
            .await,
        executor
            .handle_turn_steer(
                executor.disconnect_epoch.load(Ordering::SeqCst),
                &ChatSessionId::new("cses_other").unwrap(),
                &req.turn_id,
                "wrong session",
            )
            .await,
        executor
            .handle_turn_interrupt(old_id, &req.session_id, &req.turn_id, "stale")
            .await,
    ] {
        assert!(matches!(
            result,
            HostRpcResult::Err {
                code: HostRpcErrorCode::TurnNotRunning,
                ..
            }
        ));
    }
    assert_eq!(spy.steers.load(Ordering::SeqCst), 0);
    assert_eq!(spy.interrupts.load(Ordering::SeqCst), 0);
    let start = tokio::time::Instant::now();
    closed.send_replace(true);
    assert!(matches!(
        task.await.unwrap(),
        HostRpcResult::Err {
            code: HostRpcErrorCode::Unavailable,
            ..
        }
    ));
    assert_eq!(spy.interrupts.load(Ordering::SeqCst), 1);
    assert_eq!(start.elapsed(), SHUTDOWN_TURN_GRACE_WINDOW);
    assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 1);
    tokio::time::timeout(
        INTERRUPT_DELIVERY_TIMEOUT + Duration::from_secs(1),
        executor.turns_drained_notify.notified(),
    )
    .await
    .unwrap();
    assert!(executor.active_turns.lock().unwrap().is_empty());
    assert_eq!(executor.active_turn_count.load(Ordering::SeqCst), 0);
}
