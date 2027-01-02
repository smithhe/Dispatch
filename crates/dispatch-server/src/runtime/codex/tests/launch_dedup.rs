//! Async unit tests for concurrent launch deduplication and post-send ambiguity.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use dispatch_core::{AgentId, ExecutionId, OrgId, ProjectId, RuntimeKind, TicketId};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio::sync::Notify;
use tokio_tungstenite::accept_async;
use tokio_tungstenite::tungstenite::Message;

use crate::runtime::RuntimeAdapter;
use crate::runtime::types::{RuntimeError, RuntimeLaunchRequest};

use super::super::adapter::CodexAdapter;
use super::super::config::CodexAdapterConfig;

#[tokio::test]
async fn concurrent_codex_launches_deduplicate_atomically_and_cleanup_on_cancel() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let thread_start_calls = Arc::new(AtomicUsize::new(0));
    let gate_initialize = Arc::new(AtomicBool::new(false));
    let entered_initialize = Arc::new(Notify::new());
    let release_initialize = Arc::new(Notify::new());
    let entered_thread_start = Arc::new(Notify::new());
    let release_thread_start = Arc::new(Notify::new());

    let calls_srv = Arc::clone(&thread_start_calls);
    let gate_init_srv = Arc::clone(&gate_initialize);
    let entered_init_srv = Arc::clone(&entered_initialize);
    let release_init_srv = Arc::clone(&release_initialize);
    let entered_srv = Arc::clone(&entered_thread_start);
    let release_srv = Arc::clone(&release_thread_start);
    let server_task = tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                break;
            };
            let calls = Arc::clone(&calls_srv);
            let gate_init = Arc::clone(&gate_init_srv);
            let entered_init = Arc::clone(&entered_init_srv);
            let release_init = Arc::clone(&release_init_srv);
            let entered = Arc::clone(&entered_srv);
            let release = Arc::clone(&release_srv);
            tokio::spawn(async move {
                let Ok(mut ws) = accept_async(tcp).await else {
                    return;
                };
                while let Some(Ok(Message::Text(text))) = ws.next().await {
                    let Ok(val) = serde_json::from_str::<Value>(text.as_str()) else {
                        continue;
                    };
                    let Some(method) = val.get("method").and_then(Value::as_str) else {
                        continue;
                    };
                    let Some(id) = val.get("id").and_then(Value::as_u64) else {
                        continue;
                    };
                    let reply = match method {
                        "initialize" => {
                            if gate_init.swap(false, Ordering::SeqCst) {
                                entered_init.notify_one();
                                release_init.notified().await;
                            }
                            json!({ "jsonrpc": "2.0", "id": id, "result": {} })
                        }
                        "thread/start" => {
                            let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                            entered.notify_one();
                            release.notified().await;
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "thread": {
                                        "id": format!("codex-thread-{n}"),
                                        "status": { "type": "idle" },
                                        "turns": []
                                    }
                                }
                            })
                        }
                        "turn/start" => json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "turn": {
                                    "id": "turn-1",
                                    "status": "inProgress",
                                    "items": []
                                }
                            }
                        }),
                        _ => json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": { "code": -32601, "message": "unsupported" }
                        }),
                    };
                    if ws
                        .send(Message::Text(reply.to_string().into()))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            });
        }
    });

    let wait_for_waiter = |adapter: &CodexAdapter, key: &str| {
        let adapter_cache = Arc::clone(&adapter.cache);
        let key = key.to_string();
        async move {
            tokio::time::timeout(Duration::from_secs(2), async {
                loop {
                    let count = adapter_cache
                        .lock()
                        .unwrap_or_else(|e| e.into_inner())
                        .in_flight_launches
                        .get(&key)
                        .map(|entry| entry.tx.receiver_count())
                        .unwrap_or(0);
                    if count >= 1 {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
            })
            .await
            .expect("waiter must register on in-flight watch channel")
        }
    };

    let adapter =
        Arc::new(CodexAdapter::new(CodexAdapterConfig::new(format!("ws://{addr}"))).unwrap());
    let mut req_a = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-codex-dedup").unwrap(),
        OrgId::new("org_codex").unwrap(),
        ProjectId::new("proj_codex").unwrap(),
        TicketId::new("ticket-codex-dedup").unwrap(),
        AgentId::new("agent-codex-dedup").unwrap(),
        None,
        RuntimeKind::Codex,
        "dedup prompt",
    );
    req_a.idempotency_key = "idem-codex-shared".to_string();
    let req_b = req_a.clone();
    let mut req_conflict = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-codex-other").unwrap(),
        OrgId::new("org_codex").unwrap(),
        ProjectId::new("proj_codex").unwrap(),
        TicketId::new("ticket-codex-other").unwrap(),
        AgentId::new("agent-codex-other").unwrap(),
        None,
        RuntimeKind::Codex,
        "conflict prompt",
    );
    req_conflict.idempotency_key = "idem-codex-shared".to_string();

    // 1) Concurrent identical launch deduplicates onto a single `thread/start`, while a
    //    conflicting launch using the same `idempotency_key` fails with `InvalidRequest`.
    let ad_a = Arc::clone(&adapter);
    let task_a = tokio::spawn(async move { ad_a.launch(req_a).await });
    entered_thread_start.notified().await;

    let conflict = adapter
        .launch(req_conflict)
        .await
        .expect_err("conflicting idempotency_key must be rejected");
    assert!(matches!(conflict, RuntimeError::InvalidRequest { .. }));

    let ad_b = Arc::clone(&adapter);
    let task_b = tokio::spawn(async move { ad_b.launch(req_b).await });
    wait_for_waiter(&adapter, "idem-codex-shared").await;
    assert_eq!(adapter.in_flight_waiter_count("idem-codex-shared"), 1);

    release_thread_start.notify_one();
    let receipt_a = task_a.await.unwrap().expect("leader launch succeeds");
    let receipt_b = task_b.await.unwrap().expect("waiter launch deduplicates");
    assert_eq!(thread_start_calls.load(Ordering::SeqCst), 1);
    assert_eq!(receipt_a.handle.session_id, "codex-thread-1");
    assert_eq!(receipt_b.handle.session_id, "codex-thread-1");
    assert!(!receipt_a.deduplicated);
    assert!(receipt_b.deduplicated);

    // 2) Cancelling a leader *before* `thread/start` is sent (during `initialize` handshake)
    //    cleans up the reservation via Drop so a concurrent waiter takes over and launches
    //    exactly once.
    adapter.drop_connection().await;
    gate_initialize.store(true, Ordering::SeqCst);

    let mut req_pre_cancel = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-codex-pre-cancel").unwrap(),
        OrgId::new("org_codex").unwrap(),
        ProjectId::new("proj_codex").unwrap(),
        TicketId::new("ticket-codex-pre-cancel").unwrap(),
        AgentId::new("agent-codex-pre-cancel").unwrap(),
        None,
        RuntimeKind::Codex,
        "pre-send cancel prompt",
    );
    req_pre_cancel.idempotency_key = "idem-codex-pre-cancel".to_string();
    let req_takeover = req_pre_cancel.clone();

    let ad_cancel = Arc::clone(&adapter);
    let cancelled_leader = tokio::spawn(async move { ad_cancel.launch(req_pre_cancel).await });
    entered_initialize.notified().await;
    assert_eq!(
        thread_start_calls.load(Ordering::SeqCst),
        1,
        "thread/start must not have been sent during initialize"
    );

    let ad_takeover = Arc::clone(&adapter);
    let takeover_waiter = tokio::spawn(async move { ad_takeover.launch(req_takeover).await });
    wait_for_waiter(&adapter, "idem-codex-pre-cancel").await;

    cancelled_leader.abort();
    let _ = cancelled_leader.await;
    release_initialize.notify_one();

    entered_thread_start.notified().await;
    release_thread_start.notify_one();

    let takeover_receipt = tokio::time::timeout(Duration::from_secs(3), takeover_waiter)
        .await
        .expect("waiter must not hang after pre-send leader cancellation")
        .unwrap()
        .expect("waiter takeover succeeds cleanly after pre-send cancel");
    assert!(!takeover_receipt.deduplicated);
    assert_eq!(takeover_receipt.handle.session_id, "codex-thread-2");
    assert_eq!(thread_start_calls.load(Ordering::SeqCst), 2);

    // 3) Cancelling a leader *after* `thread/start` has been sent MUST NOT wake waiters to
    //    launch a duplicate remote execution; waiters and subsequent retries must observe
    //    `AmbiguousLaunch` until reconciled via `release_reconciled_slot`.
    let mut req_post_cancel = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-codex-post-cancel").unwrap(),
        OrgId::new("org_codex").unwrap(),
        ProjectId::new("proj_codex").unwrap(),
        TicketId::new("ticket-codex-post-cancel").unwrap(),
        AgentId::new("agent-codex-post-cancel").unwrap(),
        None,
        RuntimeKind::Codex,
        "post-send cancel prompt",
    );
    req_post_cancel.idempotency_key = "idem-codex-post-cancel".to_string();
    let req_post_waiter = req_post_cancel.clone();
    let req_post_retry = req_post_cancel.clone();

    let ad_post_leader = Arc::clone(&adapter);
    let post_leader = tokio::spawn(async move { ad_post_leader.launch(req_post_cancel).await });
    entered_thread_start.notified().await;
    assert_eq!(thread_start_calls.load(Ordering::SeqCst), 3);

    let ad_post_waiter = Arc::clone(&adapter);
    let post_waiter = tokio::spawn(async move { ad_post_waiter.launch(req_post_waiter).await });
    wait_for_waiter(&adapter, "idem-codex-post-cancel").await;

    post_leader.abort();
    let _ = post_leader.await;
    // Release the server handler for the aborted connection; waiter must still fail closed.
    release_thread_start.notify_one();

    let waiter_err = tokio::time::timeout(Duration::from_secs(3), post_waiter)
        .await
        .expect("waiter must receive AmbiguousLaunch promptly after post-send cancel")
        .unwrap()
        .expect_err("waiter must NOT launch a duplicate thread after post-send cancel");
    assert!(
        matches!(waiter_err, RuntimeError::AmbiguousLaunch { .. }),
        "expected AmbiguousLaunch for waiter, got: {waiter_err:?}"
    );
    assert_eq!(
        thread_start_calls.load(Ordering::SeqCst),
        3,
        "post-send leader cancellation must never trigger a duplicate thread/start"
    );

    // Subsequent retry with the same idempotency_key before reconciliation also fails closed
    // with `AmbiguousLaunch` and never sends another `thread/start`.
    let retry_err = adapter
        .launch(req_post_retry.clone())
        .await
        .expect_err("retry before reconciliation must preserve AmbiguousLaunch");
    assert!(
        matches!(retry_err, RuntimeError::AmbiguousLaunch { .. }),
        "expected AmbiguousLaunch on retry, got: {retry_err:?}"
    );
    assert_eq!(thread_start_calls.load(Ordering::SeqCst), 3);

    // Reconciling the execution clears the ambiguous launch reservation.
    adapter
        .release_reconciled_slot(&req_post_retry.execution_id, &req_post_retry.agent_id, None)
        .await;
    assert!(
        !adapter
            .cache
            .lock()
            .unwrap()
            .ambiguous_launches
            .contains_key("idem-codex-post-cancel")
    );

    server_task.abort();
}

#[tokio::test]
async fn codex_launch_send_error_after_send_attempt_marks_ambiguous_and_blocks_retry() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let thread_start_calls = Arc::new(AtomicUsize::new(0));

    let calls_srv = Arc::clone(&thread_start_calls);
    let server_task = tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                break;
            };
            let calls = Arc::clone(&calls_srv);
            tokio::spawn(async move {
                let Ok(mut ws) = accept_async(tcp).await else {
                    return;
                };
                while let Some(Ok(Message::Text(text))) = ws.next().await {
                    let Ok(val) = serde_json::from_str::<Value>(text.as_str()) else {
                        continue;
                    };
                    let Some(method) = val.get("method").and_then(Value::as_str) else {
                        continue;
                    };
                    let Some(id) = val.get("id").and_then(Value::as_u64) else {
                        continue;
                    };
                    let reply = match method {
                        "initialize" => json!({ "jsonrpc": "2.0", "id": id, "result": {} }),
                        "thread/start" => {
                            let n = calls.fetch_add(1, Ordering::SeqCst) + 1;
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": {
                                    "thread": {
                                        "id": format!("codex-send-err-thread-{n}"),
                                        "status": { "type": "idle" },
                                        "turns": []
                                    }
                                }
                            })
                        }
                        "turn/start" => json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "turn": {
                                    "id": "turn-1",
                                    "status": "inProgress",
                                    "items": []
                                }
                            }
                        }),
                        _ => json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": { "code": -32601, "message": "unsupported" }
                        }),
                    };
                    if ws
                        .send(Message::Text(reply.to_string().into()))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
            });
        }
    });

    let adapter = CodexAdapter::new(CodexAdapterConfig::new(format!("ws://{addr}"))).unwrap();

    // Pool a handshaken WebSocket stream that is already closed on the client side so
    // `stream.send(Message::Text(...))` deterministically returns `Ok(Err(err))` immediately
    // after `on_send_attempt` is flipped to `true` (before the read loop is entered).
    let mut closed_stream = adapter.connect_fresh(&[]).await.expect("connect_fresh");
    closed_stream.close(None).await.expect("close pooled ws");
    *adapter.connection.lock().await = Some(closed_stream);

    let mut req = RuntimeLaunchRequest::new(
        ExecutionId::new("exec-codex-send-err").unwrap(),
        OrgId::new("org_codex").unwrap(),
        ProjectId::new("proj_codex").unwrap(),
        TicketId::new("ticket-codex-send-err").unwrap(),
        AgentId::new("agent-codex-send-err").unwrap(),
        None,
        RuntimeKind::Codex,
        "send error prompt",
    );
    req.idempotency_key = "idem-codex-send-err".to_string();

    let first_err = adapter
        .launch(req.clone())
        .await
        .expect_err("send error after on_send_attempt must fail closed");
    assert!(
        matches!(
            first_err,
            RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Codex,
                ref message,
            } if !message.contains("websocket stream ended")
                && !message.contains("peer closed websocket")
        ),
        "expected AmbiguousLaunch from stream.send error, got: {first_err:?}"
    );
    assert!(
        adapter
            .cache
            .lock()
            .unwrap()
            .ambiguous_launches
            .contains_key("idem-codex-send-err"),
        "ambiguous_launches entry must be retained after stream.send error"
    );
    assert_eq!(thread_start_calls.load(Ordering::SeqCst), 0);

    // Retrying with the same idempotency_key MUST remain blocked with AmbiguousLaunch and
    // never send a duplicate `thread/start`.
    let retry_err = adapter
        .launch(req.clone())
        .await
        .expect_err("retry with same idempotency_key must remain blocked");
    assert!(
        matches!(retry_err, RuntimeError::AmbiguousLaunch { .. }),
        "expected AmbiguousLaunch on retry, got: {retry_err:?}"
    );
    assert_eq!(
        thread_start_calls.load(Ordering::SeqCst),
        0,
        "duplicate retry after send error must not send thread/start"
    );

    // Reconciling the execution clears the ambiguous entry and allows a fresh launch.
    adapter
        .release_reconciled_slot(&req.execution_id, &req.agent_id, None)
        .await;
    let recovered = adapter
        .launch(req)
        .await
        .expect("launch succeeds once reconciled slot is released");
    assert_eq!(recovered.handle.session_id, "codex-send-err-thread-1");
    assert_eq!(thread_start_calls.load(Ordering::SeqCst), 1);

    server_task.abort();
}
