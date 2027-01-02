use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use dispatch_core::{AgentId, ChatSessionId, ChatTurnId, OrgId, RuntimeKind};
use dispatch_server::hosts::{HostRpcErrorCode, HostRpcRequest, HostRpcResponse, HostRpcResult};
use dispatch_server::owner::providers::MODE_MANAGED_LOCAL;
use dispatch_server::runtime::{
    ChatProviderError, ChatProviderTurnRequest, ChatSessionCompactRequest, ChatTurnEvent,
    HarnessProvider, MockHarnessProvider,
};
use tokio::sync::{Notify, mpsc, watch};

use super::super::state::HostRuntimeExecutor;
use super::fixtures::turn_request;

#[tokio::test]
async fn shutdown_fences_and_drains_in_flight_native_compaction_and_rejects_late_requests() {
    use dispatch_server::runtime::{
        ChatProviderTurnOutput, ChatSessionCompactOutput, HarnessCapabilities,
        HarnessProviderDescriptor,
    };

    struct BlockingCompactProvider {
        entered: Arc<Notify>,
        dropped: Arc<AtomicBool>,
        compact_calls: Arc<AtomicUsize>,
    }

    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[async_trait]
    impl HarnessProvider for BlockingCompactProvider {
        fn runtime_kind(&self) -> RuntimeKind {
            RuntimeKind::Codex
        }

        fn descriptor(&self) -> HarnessProviderDescriptor {
            HarnessProviderDescriptor {
                runtime_kind: RuntimeKind::Codex,
                provider_id: "blocking_compact_test".to_string(),
                display_name: "Blocking Compact Test".to_string(),
                configured: true,
                models: Vec::new(),
                capabilities: HarnessCapabilities {
                    supports_streaming: true,
                    supports_session_resume: true,
                    supports_mcp: true,
                    supports_steer: true,
                    supports_interrupt: true,
                    supports_worktree_edits: true,
                    supports_native_compact: true,
                },
            }
        }

        async fn run_turn(
            &self,
            _req: ChatProviderTurnRequest,
            _event_tx: mpsc::Sender<ChatTurnEvent>,
        ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
            Ok(ChatProviderTurnOutput {
                new_handle: None,
                final_text: Some("ok".to_string()),
                model: None,
                interrupted: false,
            })
        }

        async fn steer_turn(
            &self,
            _session_id: &ChatSessionId,
            _turn_id: &ChatTurnId,
            _guidance: &str,
        ) -> Result<(), ChatProviderError> {
            Ok(())
        }

        async fn interrupt_turn(
            &self,
            _session_id: &ChatSessionId,
            _turn_id: &ChatTurnId,
            _reason: &str,
        ) -> Result<(), ChatProviderError> {
            Ok(())
        }

        async fn compact_session(
            &self,
            _req: ChatSessionCompactRequest,
        ) -> Result<ChatSessionCompactOutput, ChatProviderError> {
            self.compact_calls.fetch_add(1, Ordering::SeqCst);
            let _drop_flag = DropFlag(Arc::clone(&self.dropped));
            self.entered.notify_waiters();
            std::future::pending::<()>().await;
            unreachable!()
        }
    }

    let tmp = tempfile::tempdir().expect("tempdir");
    let entered = Arc::new(Notify::new());
    let dropped = Arc::new(AtomicBool::new(false));
    let compact_calls = Arc::new(AtomicUsize::new(0));
    let provider: Arc<dyn HarnessProvider> = Arc::new(BlockingCompactProvider {
        entered: Arc::clone(&entered),
        dropped: Arc::clone(&dropped),
        compact_calls: Arc::clone(&compact_calls),
    });
    let provider_for_factory = Arc::clone(&provider);

    let executor = HostRuntimeExecutor::new(tmp.path().to_path_buf())
        .with_custom_harness_factory(Arc::new(move |_| Some(Arc::clone(&provider_for_factory))));

    let org_id = OrgId::new("org_exec_cmp_sd").unwrap();
    let session_id = ChatSessionId::new("cses_exec_cmp_sd").unwrap();
    let agent_id = AgentId::new("agent_exec_cmp_sd").unwrap();

    let (out_tx, _out_rx) = mpsc::channel(8);
    let exec_in_flight = executor.clone();
    let org_in_flight = org_id.clone();
    let sess_in_flight = session_id.clone();
    let agent_in_flight = agent_id.clone();
    let in_flight = tokio::spawn(async move {
        exec_in_flight
            .handle_rpc(
                HostRpcRequest::SessionNativeCompact {
                    org_id: org_in_flight,
                    session_id: sess_in_flight,
                    agent_id: agent_in_flight,
                    runtime_kind: RuntimeKind::Codex,
                    mode: MODE_MANAGED_LOCAL.to_string(),
                    binary_path: None,
                    ws_url: None,
                    api_base_url: None,
                    api_secret: None,
                    existing_handle: serde_json::json!({ "thread_id": "thr_sd_1" }),
                    timeout_ms: 30_000,
                },
                out_tx,
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .expect("compact_session must enter before shutdown");
    assert_eq!(executor.active_compaction_count.load(Ordering::SeqCst), 1);

    // Initiate shutdown: MUST cancel and drain the in-flight compaction cleanly.
    tokio::time::timeout(Duration::from_secs(2), executor.shutdown())
        .await
        .expect("shutdown must drain in-flight compaction promptly");

    assert!(
        dropped.load(Ordering::SeqCst),
        "in-flight compact_session future must be cancelled/dropped before shutdown finishes"
    );
    assert_eq!(
        executor.active_compaction_count.load(Ordering::SeqCst),
        0,
        "active_compaction_count must return to 0 after shutdown drains"
    );
    match in_flight.await.expect("in-flight task joined") {
        HostRpcResult::Err {
            code: HostRpcErrorCode::Unavailable,
            retryable: true,
            message,
            ..
        } => {
            assert!(
                message.contains("shutting down"),
                "unexpected shutdown message: {message}"
            );
        }
        other => panic!("expected retryable Unavailable shutdown error, got {other:?}"),
    }

    // Late compaction RPC after shutdown MUST be rejected immediately without calling provider!
    let (out_tx2, _out_rx2) = mpsc::channel(8);
    let late_res = executor
        .handle_rpc(
            HostRpcRequest::SessionNativeCompact {
                org_id,
                session_id,
                agent_id,
                runtime_kind: RuntimeKind::Codex,
                mode: MODE_MANAGED_LOCAL.to_string(),
                binary_path: None,
                ws_url: None,
                api_base_url: None,
                api_secret: None,
                existing_handle: serde_json::json!({ "thread_id": "thr_sd_2" }),
                timeout_ms: 30_000,
            },
            out_tx2,
        )
        .await;
    match late_res {
        HostRpcResult::Err {
            code: HostRpcErrorCode::Unavailable,
            retryable: true,
            message,
            ..
        } => {
            assert!(
                message.contains("shutting down"),
                "unexpected late shutdown message: {message}"
            );
        }
        other => panic!("expected late compaction to fail with Unavailable, got {other:?}"),
    }
    assert_eq!(
        compact_calls.load(Ordering::SeqCst),
        1,
        "late compaction after shutdown must NOT invoke provider.compact_session"
    );
}

#[tokio::test]
async fn handle_rpc_session_native_compact_cancelled_by_tunnel_disconnect() {
    use dispatch_server::runtime::{
        ChatProviderTurnOutput, ChatSessionCompactOutput, HarnessCapabilities,
        HarnessProviderDescriptor,
    };

    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[derive(Debug)]
    struct DisconnectTestCompactProvider {
        entered: Arc<Notify>,
        dropped: Arc<AtomicBool>,
        fail_first_only: Arc<AtomicBool>,
    }

    #[async_trait]
    impl HarnessProvider for DisconnectTestCompactProvider {
        fn runtime_kind(&self) -> RuntimeKind {
            RuntimeKind::Codex
        }

        fn descriptor(&self) -> HarnessProviderDescriptor {
            HarnessProviderDescriptor {
                runtime_kind: RuntimeKind::Codex,
                provider_id: "test-disconnect-compact".to_string(),
                display_name: "Test Disconnect Compact".to_string(),
                configured: true,
                models: Vec::new(),
                capabilities: HarnessCapabilities {
                    supports_streaming: true,
                    supports_session_resume: true,
                    supports_mcp: false,
                    supports_steer: false,
                    supports_interrupt: true,
                    supports_worktree_edits: false,
                    supports_native_compact: true,
                },
            }
        }

        async fn run_turn(
            &self,
            _req: ChatProviderTurnRequest,
            _event_tx: mpsc::Sender<ChatTurnEvent>,
        ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
            unreachable!()
        }

        async fn steer_turn(
            &self,
            _session_id: &ChatSessionId,
            _turn_id: &ChatTurnId,
            _guidance: &str,
        ) -> Result<(), ChatProviderError> {
            Ok(())
        }

        async fn interrupt_turn(
            &self,
            _session_id: &ChatSessionId,
            _turn_id: &ChatTurnId,
            _reason: &str,
        ) -> Result<(), ChatProviderError> {
            Ok(())
        }

        async fn compact_session(
            &self,
            req: ChatSessionCompactRequest,
        ) -> Result<ChatSessionCompactOutput, ChatProviderError> {
            if self.fail_first_only.swap(false, Ordering::SeqCst) {
                let _drop_flag = DropFlag(Arc::clone(&self.dropped));
                self.entered.notify_waiters();
                std::future::pending::<()>().await;
                unreachable!()
            }
            Ok(ChatSessionCompactOutput {
                updated_handle: Some(req.existing_handle),
                used_tokens: Some(4_200),
                max_tokens: Some(200_000),
            })
        }
    }

    let tmp = tempfile::tempdir().expect("tempdir");
    let entered = Arc::new(Notify::new());
    let dropped = Arc::new(AtomicBool::new(false));
    let provider: Arc<dyn HarnessProvider> = Arc::new(DisconnectTestCompactProvider {
        entered: Arc::clone(&entered),
        dropped: Arc::clone(&dropped),
        fail_first_only: Arc::new(AtomicBool::new(true)),
    });
    let provider_for_factory = Arc::clone(&provider);

    let executor = HostRuntimeExecutor::new(tmp.path().to_path_buf())
        .with_custom_harness_factory(Arc::new(move |_| Some(Arc::clone(&provider_for_factory))));

    let org_id = OrgId::new("org_exec_cmp_dc").unwrap();
    let session_id = ChatSessionId::new("cses_exec_cmp_dc").unwrap();
    let agent_id = AgentId::new("agent_exec_cmp_dc").unwrap();

    let (out_tx, _out_rx) = mpsc::channel(8);
    let exec_in_flight = executor.clone();
    let org_in_flight = org_id.clone();
    let sess_in_flight = session_id.clone();
    let agent_in_flight = agent_id.clone();
    let in_flight = tokio::spawn(async move {
        exec_in_flight
            .handle_rpc(
                HostRpcRequest::SessionNativeCompact {
                    org_id: org_in_flight,
                    session_id: sess_in_flight,
                    agent_id: agent_in_flight,
                    runtime_kind: RuntimeKind::Codex,
                    mode: MODE_MANAGED_LOCAL.to_string(),
                    binary_path: None,
                    ws_url: None,
                    api_base_url: None,
                    api_secret: None,
                    existing_handle: serde_json::json!({ "thread_id": "thr_dc_1" }),
                    timeout_ms: 30_000,
                },
                out_tx,
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .expect("compact_session must enter before tunnel disconnect");
    assert_eq!(executor.active_compaction_count.load(Ordering::SeqCst), 1);

    // Drop the tunnel: MUST immediately cancel the in-flight compaction and release tracking.
    executor.handle_tunnel_disconnect().await;

    let res = tokio::time::timeout(Duration::from_secs(2), in_flight)
        .await
        .expect("in-flight compaction must terminate promptly on tunnel disconnect")
        .expect("task joined");
    match res {
        HostRpcResult::Err {
            code: HostRpcErrorCode::Unavailable,
            retryable: true,
            message,
            ..
        } => {
            assert!(
                message.to_ascii_lowercase().contains("tunnel"),
                "unexpected disconnect message: {message}"
            );
        }
        other => {
            panic!("expected retryable Unavailable tunnel disconnect error, got {other:?}")
        }
    }
    assert!(
        dropped.load(Ordering::SeqCst),
        "in-flight compact_session future must be cancelled/dropped on tunnel disconnect"
    );
    assert_eq!(
        executor.active_compaction_count.load(Ordering::SeqCst),
        0,
        "active_compaction_count must return to 0 after tunnel disconnect"
    );

    // After tunnel reconnects, a subsequent compaction succeeds normally.
    let (out_tx2, _out_rx2) = mpsc::channel(8);
    let after_reconnect = executor
        .handle_rpc(
            HostRpcRequest::SessionNativeCompact {
                org_id,
                session_id,
                agent_id,
                runtime_kind: RuntimeKind::Codex,
                mode: MODE_MANAGED_LOCAL.to_string(),
                binary_path: None,
                ws_url: None,
                api_base_url: None,
                api_secret: None,
                existing_handle: serde_json::json!({ "thread_id": "thr_dc_2" }),
                timeout_ms: 30_000,
            },
            out_tx2,
        )
        .await;
    match after_reconnect {
        HostRpcResult::Ok {
            payload:
                HostRpcResponse::SessionNativeCompacted {
                    used_tokens: Some(4_200),
                    max_tokens: Some(200_000),
                    ..
                },
        } => {}
        other => panic!("expected compaction after reconnect to succeed, got {other:?}"),
    }
}

#[tokio::test]
async fn handle_rpc_session_native_compact_cancelled_by_closed_outbound_tx() {
    assert_admitted_compaction_cancelled(false).await;
}

#[tokio::test]
async fn reader_exit_during_resolution_prevents_native_compaction() {
    let tmp = tempfile::tempdir().unwrap();
    let (tx, _rx) = mpsc::channel(8);
    let (closed, closed_rx) = watch::channel(false);
    let mock = Arc::new(MockHarnessProvider::new(
        RuntimeKind::Codex,
        dispatch_server::runtime::HarnessCapabilities {
            supports_native_compact: true,
            ..Default::default()
        },
    ));
    let provider = mock.clone();
    let executor = HostRuntimeExecutor::new(tmp.path().into()).with_custom_harness_factory(
        Arc::new(move |_| {
            closed.send_replace(true);
            Some(provider.clone())
        }),
    );
    let req = turn_request();
    let compact = HostRpcRequest::SessionNativeCompact {
        org_id: req.org_id,
        session_id: req.session_id,
        agent_id: req.agent_id,
        runtime_kind: req.runtime_kind,
        mode: req.mode,
        binary_path: None,
        ws_url: None,
        api_base_url: None,
        api_secret: None,
        existing_handle: serde_json::json!({"thread_id": "thr_reader"}),
        timeout_ms: req.timeout_ms,
    };
    let result = executor
        .clone()
        .prepare_rpc(compact, tx.clone(), closed_rx)
        .await;
    assert!(matches!(
        result,
        HostRpcResult::Err {
            code: HostRpcErrorCode::Unavailable,
            retryable: true,
            ..
        }
    ));
    assert!(!tx.is_closed());
    assert!(mock.compact_calls().is_empty());
    assert_eq!(executor.active_compaction_count.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn reader_exit_cancels_admitted_native_compaction_with_live_writer() {
    assert_admitted_compaction_cancelled(true).await;
}

async fn assert_admitted_compaction_cancelled(close_reader: bool) {
    use dispatch_server::runtime::{
        ChatProviderTurnOutput, ChatSessionCompactOutput, HarnessCapabilities,
        HarnessProviderDescriptor,
    };

    struct DropFlag(Arc<AtomicBool>);
    impl Drop for DropFlag {
        fn drop(&mut self) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    #[derive(Debug)]
    struct OutboundClosedCompactProvider {
        calls: Arc<AtomicUsize>,
        entered: Arc<Notify>,
        dropped: Arc<AtomicBool>,
    }

    #[async_trait]
    impl HarnessProvider for OutboundClosedCompactProvider {
        fn runtime_kind(&self) -> RuntimeKind {
            RuntimeKind::Codex
        }

        fn descriptor(&self) -> HarnessProviderDescriptor {
            HarnessProviderDescriptor {
                runtime_kind: RuntimeKind::Codex,
                provider_id: "test-outbound-closed-compact".to_string(),
                display_name: "Test Outbound Closed Compact".to_string(),
                configured: true,
                models: Vec::new(),
                capabilities: HarnessCapabilities {
                    supports_streaming: true,
                    supports_session_resume: true,
                    supports_mcp: false,
                    supports_steer: false,
                    supports_interrupt: true,
                    supports_worktree_edits: false,
                    supports_native_compact: true,
                },
            }
        }

        async fn run_turn(
            &self,
            _req: ChatProviderTurnRequest,
            _event_tx: mpsc::Sender<ChatTurnEvent>,
        ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
            unreachable!()
        }

        async fn steer_turn(
            &self,
            _session_id: &ChatSessionId,
            _turn_id: &ChatTurnId,
            _guidance: &str,
        ) -> Result<(), ChatProviderError> {
            Ok(())
        }

        async fn interrupt_turn(
            &self,
            _session_id: &ChatSessionId,
            _turn_id: &ChatTurnId,
            _reason: &str,
        ) -> Result<(), ChatProviderError> {
            Ok(())
        }

        async fn compact_session(
            &self,
            _req: ChatSessionCompactRequest,
        ) -> Result<ChatSessionCompactOutput, ChatProviderError> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let _drop_flag = DropFlag(Arc::clone(&self.dropped));
            self.entered.notify_waiters();
            std::future::pending::<()>().await;
            unreachable!()
        }
    }

    let tmp = tempfile::tempdir().expect("tempdir");
    let calls = Arc::new(AtomicUsize::new(0));
    let entered = Arc::new(Notify::new());
    let dropped = Arc::new(AtomicBool::new(false));
    let provider: Arc<dyn HarnessProvider> = Arc::new(OutboundClosedCompactProvider {
        calls: Arc::clone(&calls),
        entered: Arc::clone(&entered),
        dropped: Arc::clone(&dropped),
    });
    let provider_for_factory = Arc::clone(&provider);

    let executor = HostRuntimeExecutor::new(tmp.path().to_path_buf())
        .with_custom_harness_factory(Arc::new(move |_| Some(Arc::clone(&provider_for_factory))));

    let org_id = OrgId::new("org_exec_cmp_tx").unwrap();
    let session_id = ChatSessionId::new("cses_exec_cmp_tx").unwrap();
    let agent_id = AgentId::new("agent_exec_cmp_tx").unwrap();

    // 1. Pre-closed `outbound_tx` MUST fail fast before invoking `provider.compact_session`.
    let (closed_tx, closed_rx) = mpsc::channel(8);
    drop(closed_rx);
    let fast_res = executor
        .handle_rpc(
            HostRpcRequest::SessionNativeCompact {
                org_id: org_id.clone(),
                session_id: session_id.clone(),
                agent_id: agent_id.clone(),
                runtime_kind: RuntimeKind::Codex,
                mode: MODE_MANAGED_LOCAL.to_string(),
                binary_path: None,
                ws_url: None,
                api_base_url: None,
                api_secret: None,
                existing_handle: serde_json::json!({ "thread_id": "thr_tx_pre" }),
                timeout_ms: 30_000,
            },
            closed_tx,
        )
        .await;
    match fast_res {
        HostRpcResult::Err {
            code: HostRpcErrorCode::Unavailable,
            retryable: true,
            message,
            ..
        } => {
            assert!(
                message.to_ascii_lowercase().contains("tunnel"),
                "unexpected pre-closed message: {message}"
            );
        }
        other => panic!("expected retryable Unavailable on closed outbound_tx, got {other:?}"),
    }
    assert_eq!(
        calls.load(Ordering::SeqCst),
        0,
        "pre-closed outbound_tx must fail fast without calling provider.compact_session"
    );
    assert_eq!(executor.active_compaction_count.load(Ordering::SeqCst), 0);

    // 2. Reader and writer exits must independently cancel an admitted compaction.
    let (out_tx, out_rx) = mpsc::channel(8);
    let (closed, closed_rx) = watch::channel(false);
    let writer = out_tx.clone();
    let exec_in_flight = executor.clone();
    let in_flight = tokio::spawn(async move {
        exec_in_flight
            .prepare_rpc(
                HostRpcRequest::SessionNativeCompact {
                    org_id,
                    session_id,
                    agent_id,
                    runtime_kind: RuntimeKind::Codex,
                    mode: MODE_MANAGED_LOCAL.to_string(),
                    binary_path: None,
                    ws_url: None,
                    api_base_url: None,
                    api_secret: None,
                    existing_handle: serde_json::json!({ "thread_id": "thr_tx_mid" }),
                    timeout_ms: 30_000,
                },
                out_tx,
                closed_rx,
            )
            .await
    });

    tokio::time::timeout(Duration::from_secs(2), entered.notified())
        .await
        .expect("compact_session must enter before disconnect");
    assert_eq!(executor.active_compaction_count.load(Ordering::SeqCst), 1);

    if close_reader {
        closed.send_replace(true);
    } else {
        drop(out_rx);
    }

    let mid_res = tokio::time::timeout(Duration::from_secs(2), in_flight)
        .await
        .expect("in-flight compaction must cancel promptly on disconnect")
        .expect("task joined");
    if close_reader {
        assert!(!writer.is_closed());
        assert_eq!(executor.disconnect_epoch.load(Ordering::SeqCst), 0);
    }
    match mid_res {
        HostRpcResult::Err {
            code: HostRpcErrorCode::Unavailable,
            retryable: true,
            message,
            ..
        } => {
            assert!(
                message.to_ascii_lowercase().contains("tunnel"),
                "unexpected mid-flight closed message: {message}"
            );
        }
        other => {
            panic!("expected retryable Unavailable on disconnect, got {other:?}")
        }
    }
    assert!(
        dropped.load(Ordering::SeqCst),
        "in-flight compact_session future must be dropped on disconnect"
    );
    assert_eq!(executor.active_compaction_count.load(Ordering::SeqCst), 0);
}
