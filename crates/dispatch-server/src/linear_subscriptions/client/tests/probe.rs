//! Unit tests for subscribe probe framing and deadline handling.

use std::pin::Pin;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message;

use crate::linear_subscriptions::ServerMessage;

use super::super::probe::probe_subscribe_operation;
use super::super::types::SubscriptionOperation;

#[tokio::test]
async fn probe_subscribe_operation_pong_write_spanning_accept_deadline_succeeds() {
    use std::io;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::task::{Context, Poll, Waker};
    use tokio::io::{AsyncRead, AsyncWrite, DuplexStream, ReadBuf};
    use tokio::sync::Notify;
    use tokio_tungstenite::WebSocketStream;
    use tokio_tungstenite::tungstenite::protocol::Role;

    struct GatedWriteStream {
        inner: DuplexStream,
        gate_writes: Arc<AtomicBool>,
        write_blocked: Arc<Notify>,
        write_waker: Arc<Mutex<Option<Waker>>>,
    }

    impl AsyncRead for GatedWriteStream {
        fn poll_read(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            Pin::new(&mut self.inner).poll_read(cx, buf)
        }
    }

    impl AsyncWrite for GatedWriteStream {
        fn poll_write(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            if self.gate_writes.load(Ordering::SeqCst) {
                *self.write_waker.lock().unwrap() = Some(cx.waker().clone());
                self.write_blocked.notify_one();
                return Poll::Pending;
            }
            Pin::new(&mut self.inner).poll_write(cx, buf)
        }

        fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.inner).poll_flush(cx)
        }

        fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Pin::new(&mut self.inner).poll_shutdown(cx)
        }
    }

    let (client_io, server_io) = tokio::io::duplex(4096);
    let gate_writes = Arc::new(AtomicBool::new(false));
    let write_blocked = Arc::new(Notify::new());
    let write_waker: Arc<Mutex<Option<Waker>>> = Arc::new(Mutex::new(None));

    let gated_client = GatedWriteStream {
        inner: client_io,
        gate_writes: Arc::clone(&gate_writes),
        write_blocked: Arc::clone(&write_blocked),
        write_waker: Arc::clone(&write_waker),
    };
    let mut client_ws = WebSocketStream::from_raw_socket(gated_client, Role::Client, None).await;
    let mut server_ws = WebSocketStream::from_raw_socket(server_io, Role::Server, None).await;

    let op = SubscriptionOperation::new("probe-sub", "subscription { issueUpdated { id } }");
    let mut probe_task = tokio::spawn(async move {
        probe_subscribe_operation(
            &mut client_ws,
            &op,
            Duration::from_secs(3),
            Duration::from_secs(2),
            "secret",
        )
        .await
    });

    let _sub = server_ws.next().await.expect("sub").expect("frame");
    let barrier = server_ws.next().await.expect("barrier").expect("frame");
    let barrier_json: Value = match barrier {
        Message::Text(t) => serde_json::from_str(t.as_ref()).expect("barrier ping JSON"),
        other => panic!("expected text barrier ping frame, got {other:?}"),
    };
    assert_eq!(
        barrier_json.get("type").and_then(Value::as_str),
        Some("ping"),
        "expected subscribe probe barrier ping, got {barrier_json}"
    );
    let barrier_payload = barrier_json.get("payload").cloned();
    assert_eq!(
        barrier_payload,
        Some(json!({ "subscribe_probe": true })),
        "barrier ping must carry correlated subscribe_probe payload so accept_deadline is 150ms"
    );
    // Correlated pong sets `accept_deadline = now + 150ms`.
    server_ws
        .send(Message::Text(
            serde_json::to_string(&ServerMessage::Pong {
                payload: barrier_payload,
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

    // Gate client writes and send a server ping so the client's pong write is held pending
    // across `accept_deadline` (150ms) before releasing well within `probe_deadline` (3s).
    gate_writes.store(true, Ordering::SeqCst);
    server_ws
        .send(Message::Text(
            serde_json::to_string(&ServerMessage::Ping {
                payload: Some(json!({ "from": "server-spanning-accept" })),
            })
            .unwrap()
            .into(),
        ))
        .await
        .unwrap();

    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::select! {
            () = write_blocked.notified() => {}
            res = &mut probe_task => {
                panic!("probe_task exited before hitting gated pong write: {res:?}");
            }
        }
    })
    .await
    .expect("timed out waiting for client to enter gated pong write");
    tokio::time::sleep(Duration::from_millis(250)).await;
    assert!(
        !probe_task.is_finished(),
        "pong write must stay bounded by probe_deadline rather than failing at accept_deadline"
    );

    gate_writes.store(false, Ordering::SeqCst);
    if let Some(waker) = write_waker.lock().unwrap().take() {
        waker.wake();
    }

    let pong_frame = server_ws.next().await.expect("pong").expect("frame");
    match pong_frame {
        Message::Text(text) => {
            let parsed: Value = serde_json::from_str(text.as_ref()).expect("json");
            assert_eq!(parsed.get("type").and_then(Value::as_str), Some("pong"));
        }
        other => panic!("expected pong text frame, got {other:?}"),
    }

    let complete_frame = server_ws.next().await.expect("complete").expect("frame");
    match complete_frame {
        Message::Text(text) => {
            let parsed: Value = serde_json::from_str(text.as_ref()).expect("json");
            assert_eq!(parsed.get("type").and_then(Value::as_str), Some("complete"));
        }
        other => panic!("expected complete text frame, got {other:?}"),
    }

    let probe_result = probe_task.await.expect("join probe task");
    assert_eq!(probe_result, Ok(()));
}
