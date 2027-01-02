//! Offline contracts at the public provider boundary. Only the upstream peers are scripted.
//! Each test owns its sockets or child process. Protocol messages drive all synchronization.

use std::time::Duration;

use dispatch_core::{AgentId, ChatAutonomyMode, ChatSessionId, ChatTurnId, OrgId};
use dispatch_server::runtime::{
    ChatProviderError as Error, ChatProviderTurnOutput, ChatProviderTurnRequest as Request,
    ChatTurnEvent as Event, HarnessProvider,
};
use serde_json::{Value, json};
use tokio::{net::TcpListener, sync::mpsc, time::timeout};

const BUDGET: Duration = Duration::from_secs(10);

fn request(seq: i64, handle: Option<Value>) -> Request {
    Request {
        org_id: OrgId::new("org_contract").unwrap(),
        session_id: ChatSessionId::new("chat_contract").unwrap(),
        turn_id: ChatTurnId::new(format!("turn_{seq}")).unwrap(),
        turn_seq: seq,
        agent_id: AgentId::new("agent_contract").unwrap(),
        agent_name: "Test agent".into(),
        agent_role: "Engineer".into(),
        model: None,
        profile: None,
        prompt: format!("Question {seq}"),
        workspace_context: String::new(),
        history: vec![],
        effective_autonomy: ChatAutonomyMode::PlanReadOnly,
        working_directory: None,
        repository: Some("example/project".into()),
        base_ref: Some("main".into()),
        existing_handle: handle,
        mcp_bridge: None,
        timeout: BUDGET,
        approval_bridge: None,
        approval_timeout: Some(BUDGET),
    }
}

fn delta(text: &str) -> Event {
    Event::DeltaText { delta: text.into() }
}

// Bound both sides, including control acknowledgements, channel closure and teardown.
// Polling the script here also propagates peer assertion failures directly to the test.
async fn scripted<T>(operation: impl Future<Output = T>, peer: impl Future<Output = ()>) -> T {
    timeout(BUDGET, async { tokio::join!(operation, peer).0 })
        .await
        .expect("provider or scripted peer stalled")
}

struct Turn {
    result: Result<ChatProviderTurnOutput, Error>,
    events: Vec<Event>,
}

impl Turn {
    fn completed(self, expected: &str, events: &[Event]) -> Value {
        let output = self.result.expect("turn should complete");
        assert!(!output.interrupted);
        assert_eq!(output.final_text.as_deref(), Some(expected));
        assert_eq!(self.events, events);
        output.new_handle.expect("missing reusable handle")
    }

    fn expired(self, expected: &str) {
        assert!(
            matches!(&self.result, Err(Error::HandleExpired { reason }) if reason.contains(expected)),
            "{:?}",
            self.result
        );
        assert!(self.events.is_empty(), "expired handle started a turn");
    }
}

async fn turn(provider: &dyn HarnessProvider, req: &Request) -> Turn {
    observe_turn(provider, req, async |_| {}).await
}

async fn observe_turn(
    provider: &dyn HarnessProvider,
    req: &Request,
    mut on_event: impl AsyncFnMut(&Event),
) -> Turn {
    let (tx, mut rx) = mpsc::channel(16);
    let collect = async {
        let mut events = Vec::new();
        while let Some(event) = rx.recv().await {
            // run_turn's return value is the sole terminal outcome. The engine owns
            // publication of terminal events. Drain to EOF to catch late duplicates.
            assert!(
                !matches!(
                    event,
                    Event::TurnCompleted { .. }
                        | Event::TurnInterrupted { .. }
                        | Event::TurnFailed { .. }
                ),
                "extra terminal event: {event:?}"
            );
            on_event(&event).await;
            events.push(event);
        }
        events
    };
    let (result, mut events) = tokio::join!(provider.run_turn(req.clone(), tx), collect);
    assert_eq!(
        provider
            .interrupt_turn(&req.session_id, &req.turn_id, "late stop")
            .await,
        Err(Error::TurnNotRunning)
    );
    if provider.capabilities().supports_steer {
        assert_eq!(
            provider
                .steer_turn(&req.session_id, &req.turn_id, "late steer")
                .await,
            Err(Error::TurnNotRunning)
        );
    }
    if !matches!(result, Err(Error::HandleExpired { .. })) {
        let start = Event::TurnStarted {
            runtime_kind: provider.runtime_kind(),
            model: req.model.clone(),
            resumed_session: req.existing_handle.is_some(),
        };
        assert_eq!(events.first(), Some(&start), "turn result: {result:?}");
        events.remove(0);
    }
    Turn { result, events }
}

mod codex {
    use dispatch_server::runtime::{
        ChatSessionCompactOutput, ChatSessionCompactRequest, CodexAdapterConfig, CodexChatProvider,
    };
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpStream;
    use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

    use super::*;

    async fn fixture() -> (CodexChatProvider, TcpListener) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let cfg = CodexAdapterConfig::new(format!("ws://{}", listener.local_addr().unwrap()));
        (CodexChatProvider::new(cfg).unwrap(), listener)
    }

    struct Peer(WebSocketStream<TcpStream>);

    impl Peer {
        async fn connect(listener: &TcpListener) -> Self {
            let (stream, _) = listener.accept().await.unwrap();
            let mut peer = Self(accept_async(stream).await.unwrap());
            let init = peer.read("initialize").await;
            peer.reply(&init, json!({})).await;
            assert!(peer.read("initialized").await.get("id").is_none());
            peer
        }

        async fn read(&mut self, method: &str) -> Value {
            let frame = self.0.next().await.unwrap().unwrap();
            let rpc: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
            assert_eq!(rpc["method"], method, "{rpc}");
            rpc
        }

        async fn send(&mut self, rpc: Value) {
            self.0.send(Message::text(rpc.to_string())).await.unwrap();
        }

        async fn reply(&mut self, request: &Value, result: Value) {
            self.send(json!({"jsonrpc": "2.0", "id": request["id"], "result": result}))
                .await;
        }

        async fn notify(&mut self, method: &str, params: Value) {
            self.send(json!({"jsonrpc": "2.0", "method": method, "params": params}))
                .await;
        }

        async fn start(listener: &TcpListener, req: &Request) -> Self {
            let mut peer = Self::connect(listener).await;
            let thread = if req.existing_handle.is_some() {
                let resume = peer.read("thread/resume").await;
                assert_eq!(resume["params"]["threadId"], "thread-a");
                resume
            } else {
                let new = peer.read("thread/start").await;
                assert_eq!(new["params"]["ephemeral"], false);
                new
            };
            peer.reply(&thread, json!({"thread": {"id": "thread-a"}}))
                .await;
            let start = peer.read("turn/start").await;
            let params = &start["params"];
            assert_eq!(params["threadId"], "thread-a");
            assert!(
                params["input"][0]["text"]
                    .as_str()
                    .unwrap()
                    .ends_with(&req.prompt)
            );
            peer.reply(&start, json!({"turn": {"id": "remote-turn"}}))
                .await;
            peer
        }

        async fn usage(&mut self, turn: &str, used: u64) {
            self.notify(
                "thread/tokenUsage/updated",
                json!({
                    "threadId": "thread-a", "turnId": turn,
                    "tokenUsage": {"last": {"totalTokens": used}, "modelContextWindow": 8192}
                }),
            )
            .await;
        }

        async fn finish(&mut self, turn: &str, status: &str) {
            self.notify(
                "turn/completed",
                json!({
                    "threadId": "thread-a", "turn": {"id": turn, "status": status}
                }),
            )
            .await;
        }
    }

    #[tokio::test]
    async fn streams_tools_usage_and_text_then_resumes_until_the_thread_expires() {
        let (provider, listener) = fixture().await;
        let first = request(1, None);
        let run = scripted(turn(&provider, &first), async {
            let mut peer = Peer::start(&listener, &first).await;
            let tool = json!({"id": "call-7", "type": "commandExecution", "command": "pwd"});
            peer.notify("item/started", json!({"item": tool})).await;
            peer.notify(
                "item/completed",
                json!({"item": {
                    "id": "call-7", "type": "commandExecution",
                    "status": "completed", "output": "workspace"
                }}),
            )
            .await;
            for chunk in ["All ", "done"] {
                peer.notify("item/agentMessage/delta", json!({"delta": chunk}))
                    .await;
            }
            peer.usage("remote-turn", 321).await;
            peer.finish("remote-turn", "completed").await;
        })
        .await;
        let handle = run.completed(
            "All done",
            &[
                Event::ToolCallStarted {
                    call_id: "call-7".into(),
                    tool_name: "commandExecution".into(),
                    summary: Some("pwd".into()),
                },
                Event::ToolCallCompleted {
                    call_id: "call-7".into(),
                    tool_name: "commandExecution".into(),
                    succeeded: true,
                    summary: Some("workspace".into()),
                },
                delta("All "),
                delta("done"),
                Event::ContextUsageUpdated {
                    used_tokens: 321,
                    max_tokens: 8192,
                },
            ],
        );
        assert_eq!(handle["provider"], "codex");
        assert_eq!(handle["thread_id"], "thread-a");

        let second = request(2, Some(handle.clone()));
        let resumed = scripted(turn(&provider, &second), async {
            let mut peer = Peer::start(&listener, &second).await;
            peer.notify("item/agentMessage/delta", json!({"delta": "Again"}))
                .await;
            peer.finish("remote-turn", "completed").await;
        })
        .await;
        assert_eq!(resumed.completed("Again", &[delta("Again")]), handle);

        let third = request(3, Some(handle));
        scripted(turn(&provider, &third), async {
            let mut peer = Peer::connect(&listener).await;
            let resume = peer.read("thread/resume").await;
            assert_eq!(resume["params"]["threadId"], "thread-a");
            peer.send(json!({"jsonrpc": "2.0", "id": resume["id"],
                "error": {"code": -32000, "message": "Thread not found: thread-a"}}))
                .await;
        })
        .await
        .expired("Thread not found: thread-a");
    }

    #[tokio::test]
    async fn steer_and_interrupt_correlate_to_the_remote_turn() {
        let (provider, listener) = fixture().await;
        let req = request(1, None);
        let run = observe_turn(&provider, &req, async |event| {
            if event == &delta("Draft") {
                provider
                    .steer_turn(&req.session_id, &req.turn_id, "Revise")
                    .await
                    .unwrap();
                provider
                    .interrupt_turn(&req.session_id, &req.turn_id, "Stop")
                    .await
                    .unwrap();
            }
        });
        let outcome = scripted(run, async {
            let mut peer = Peer::start(&listener, &req).await;
            peer.notify("item/agentMessage/delta", json!({"delta": "Draft"}))
                .await;
            let steer = peer.read("turn/steer").await;
            assert_eq!(
                steer["params"],
                json!({
                    "threadId": "thread-a", "expectedTurnId": "remote-turn",
                    "input": [{"type": "text", "text": "Revise"}]
                })
            );
            peer.reply(&steer, json!({})).await;
            let stop = peer.read("turn/interrupt").await;
            assert_eq!(
                stop["params"],
                json!({
                    "threadId": "thread-a", "turnId": "remote-turn", "reason": "Stop"
                })
            );
            peer.reply(&stop, json!({})).await;
            peer.finish("remote-turn", "interrupted").await;
        })
        .await;
        assert_eq!(outcome.events, [delta("Draft")]);
        assert_eq!(
            outcome.result,
            Err(Error::Interrupted {
                partial_text: Some("Draft".into()),
                reason: "turn interrupted".into()
            })
        );
    }

    async fn compact(
        script: impl AsyncFnOnce(&mut Peer, Value),
    ) -> Result<ChatSessionCompactOutput, Error> {
        let (provider, listener) = fixture().await;
        let req = request(1, None);
        let compact = provider.compact_session(ChatSessionCompactRequest {
            org_id: req.org_id,
            session_id: req.session_id,
            existing_handle: json!({"provider": "codex", "thread_id": "old", "has_mcp": false}),
            working_directory: None,
            timeout: BUDGET,
        });
        scripted(compact, async {
            let mut peer = Peer::connect(&listener).await;
            let resume = peer.read("thread/resume").await;
            assert_eq!(resume["params"]["threadId"], "old");
            peer.reply(&resume, json!({"thread": {"id": "thread-a"}}))
                .await;
            let start = peer.read("thread/compact/start").await;
            assert_eq!(start["params"]["threadId"], "thread-a");
            script(&mut peer, start).await;
        })
        .await
    }

    fn assert_compacted(output: ChatSessionCompactOutput) {
        assert_eq!(
            output,
            ChatSessionCompactOutput {
                updated_handle: Some(
                    json!({"provider": "codex", "thread_id": "thread-a", "has_mcp": false})
                ),
                used_tokens: Some(42),
                max_tokens: Some(8192),
            }
        );
    }

    #[tokio::test]
    async fn compaction_item_identifies_the_turn_when_ack_has_no_id() {
        let output = compact(async |peer, start| {
            peer.reply(&start, json!({})).await;
            let item = json!({"threadId": "thread-a", "turnId": "compact",
                "item": {"id": "item-1", "type": "contextCompaction"}});
            peer.notify("item/started", item.clone()).await;
            peer.notify("item/completed", item).await;
            peer.usage("compact", 42).await;
            peer.finish("compact", "completed").await;
        })
        .await
        .unwrap();
        assert_compacted(output);
    }

    #[tokio::test]
    async fn compaction_replays_completion_and_usage_received_before_ack() {
        let output = compact(async |peer, start| {
            peer.finish("unrelated", "failed").await;
            peer.notify(
                "thread/compacted",
                json!({"threadId": "thread-a", "turnId": "compact"}),
            )
            .await;
            peer.finish("compact", "completed").await;
            peer.usage("compact", 42).await;
            peer.reply(&start, json!({"turnId": "compact"})).await;
        })
        .await
        .unwrap();
        assert_compacted(output);
    }

    #[tokio::test]
    async fn compaction_ignores_other_turns_and_threads_and_accepts_confirmed_close() {
        let output = compact(async |peer, start| {
            peer.reply(&start, json!({"turnId": "compact"})).await;
            peer.finish("other", "failed").await;
            peer.notify(
                "turn/completed",
                json!({
                    "threadId": "other-thread", "turn": {"id": "compact", "status": "failed"}
                }),
            )
            .await;
            peer.usage("compact", 42).await;
            peer.usage("other", 999).await;
            peer.notify(
                "thread/compacted",
                json!({"threadId": "thread-a", "turnId": "compact"}),
            )
            .await;
            peer.0.close(None).await.unwrap();
        })
        .await
        .unwrap();
        assert_compacted(output);
    }

    #[tokio::test]
    async fn unrelated_confirmation_cannot_turn_a_premature_close_into_success() {
        let err = compact(async |peer, start| {
            peer.reply(&start, json!({"turnId": "compact"})).await;
            peer.notify(
                "thread/compacted",
                json!({"threadId": "thread-a", "turnId": "other"}),
            )
            .await;
            peer.finish("other", "completed").await;
            peer.0.close(None).await.unwrap();
        })
        .await
        .unwrap_err();
        assert_eq!(
            err,
            Error::Unavailable {
                reason: "codex compaction stream closed before completion".into(),
                retryable: true
            }
        );
    }

    #[tokio::test]
    async fn compaction_transport_loss_even_after_a_marker_is_retryable() {
        let err = compact(async |peer, start| {
            peer.reply(&start, json!({"turnId": "compact"})).await;
            peer.notify(
                "thread/compacted",
                json!({"threadId": "thread-a", "turnId": "compact"}),
            )
            .await;
            // Drop TCP without a WebSocket close frame.
        })
        .await
        .unwrap_err();
        assert!(
            matches!(err, Error::Unavailable { retryable: true, ref reason } if !reason.contains("timed out")),
            "{err:?}"
        );
    }
}

mod acp {
    use std::sync::Arc;

    use async_trait::async_trait;
    use dispatch_core::{ActionType, DecisionCardId};
    use dispatch_server::runtime::{
        AcpChatProvider, CancelApprovalOutcome, ChatApprovalBridge, ChatApprovalDecision,
        ChatApprovalRequest, PendingChatApproval,
    };
    use dispatch_server::writing::AcpHarnessConfig;
    use tokio::sync::oneshot;

    use super::*;

    async fn with_peer(scenario: &str, exercise: impl AsyncFnOnce(&AcpChatProvider)) {
        // Use the production pipe transport and its isolated working directory.
        // -I -S keeps local Python configuration and installed packages out of the peer.
        let provider = AcpChatProvider::antigravity(AcpHarnessConfig {
            binary: "python3".into(),
            args: vec![
                "-I".into(),
                "-S".into(),
                "-u".into(),
                "-c".into(),
                include_str!("provider_public_contracts/acp_peer.py").into(),
                scenario.into(),
            ],
            handshake_timeout: BUDGET,
            cancel_grace: Duration::from_secs(5),
            ..Default::default()
        })
        .unwrap();
        timeout(BUDGET, async {
            exercise(&provider).await;
            provider.evict_all_sessions().await;
        })
        .await
        .expect("ACP exchange or teardown stalled");
    }

    #[tokio::test]
    async fn streams_then_reuses_the_live_process_until_eviction() {
        with_peer("pool", async |provider| {
            let first = request(1, None);
            let handle = turn(provider, &first)
                .await
                .completed("Hello there", &[delta("Hello "), delta("there")]);
            assert_eq!(handle["provider"], "antigravity");
            assert_eq!(handle["session_id"], "session-a");

            // Only the original process can answer the second prompt. Any cold load fails.
            let second = request(2, Some(handle.clone()));
            let resumed = turn(provider, &second)
                .await
                .completed("Still here", &[delta("Still here")]);
            assert_eq!(resumed, handle);
            provider
                .evict_session(&first.org_id, &first.session_id)
                .await;
            turn(provider, &request(3, Some(resumed)))
                .await
                .expired("Session expired");
        })
        .await;
    }

    enum Approval {
        Requested(ChatApprovalRequest, oneshot::Sender<ChatApprovalDecision>),
        Cancelled(DecisionCardId),
    }

    struct Bridge(mpsc::UnboundedSender<Approval>);

    fn card() -> DecisionCardId {
        DecisionCardId::new("card_edit").unwrap()
    }

    #[async_trait]
    impl ChatApprovalBridge for Bridge {
        async fn request_approval(&self, req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            let (tx, rx) = oneshot::channel();
            self.0.send(Approval::Requested(req, tx)).unwrap();
            Some(PendingChatApproval::new(card(), rx, || true))
        }

        async fn cancel_approval(
            &self,
            id: &DecisionCardId,
            _: &str,
            _: &str,
        ) -> CancelApprovalOutcome {
            self.0.send(Approval::Cancelled(id.clone())).unwrap();
            CancelApprovalOutcome::Cancelled
        }
    }

    fn with_bridge(mode: ChatAutonomyMode) -> (Request, mpsc::UnboundedReceiver<Approval>) {
        let (tx, rx) = mpsc::unbounded_channel();
        let mut req = request(1, None);
        req.effective_autonomy = mode;
        req.approval_bridge = Some(Arc::new(Bridge(tx)));
        (req, rx)
    }

    #[tokio::test]
    async fn owner_approval_selects_allow_once_even_when_allow_always_is_first() {
        with_peer("permission", async |provider| {
            let (req, mut inbox) = with_bridge(ChatAutonomyMode::ApprovalRequired);
            let approve = async {
                let Some(Approval::Requested(action, decision)) = inbox.recv().await else {
                    panic!("expected a pending approval");
                };
                assert_eq!(action.action, ActionType::PushCode);
                assert!(action.summary.contains("Edit README"));
                assert_eq!(action.repository, req.repository);
                decision
                    .send(ChatApprovalDecision::Approved {
                        decision_card_id: card(),
                        resolution: "approved".into(),
                    })
                    .unwrap();
            };
            let (run, ()) = tokio::join!(turn(provider, &req), approve);
            // The child echoes the option ID from the actual JSON-RPC response.
            run.completed("one-edit", &[delta("one-edit")]);
            assert!(inbox.is_empty());
        })
        .await;
    }

    #[tokio::test]
    async fn read_only_declines_the_edit_without_consulting_the_bridge() {
        with_peer("permission", async |provider| {
            let (req, inbox) = with_bridge(ChatAutonomyMode::PlanReadOnly);
            let run = turn(provider, &req).await;
            assert!(inbox.is_empty());
            run.completed(
                "decline",
                &[
                    Event::ApprovalResolved {
                        decision_card_id: None,
                        approved: false,
                        resolution: "declined_read_only".into(),
                        reason: Some(
                            "permission request blocked under plan_read_only autonomy".into(),
                        ),
                    },
                    delta("decline"),
                ],
            );
        })
        .await;
    }

    #[tokio::test]
    async fn steering_cancels_the_prompt_then_sends_guidance_on_the_same_session() {
        with_peer("steer", async |provider| {
            let req = request(1, None);
            let run = observe_turn(provider, &req, async |event| {
                if event == &delta("Draft") {
                    provider
                        .steer_turn(&req.session_id, &req.turn_id, "Revise")
                        .await
                        .unwrap();
                }
            })
            .await;
            run.completed("Draft\n\nRevised", &[delta("Draft"), delta("\n\nRevised")]);
        })
        .await;
    }

    #[tokio::test]
    async fn interrupt_during_a_pending_prompt_preserves_partial_text() {
        with_peer("stop", async |provider| {
            let req = request(1, None);
            let run = observe_turn(provider, &req, async |event| {
                if event == &delta("Draft") {
                    provider
                        .interrupt_turn(&req.session_id, &req.turn_id, "Stop")
                        .await
                        .unwrap();
                }
            })
            .await;
            // The second chunk is sent only once the child receives session/cancel.
            assert_eq!(run.events, [delta("Draft"), delta(" stopped")]);
            assert_eq!(
                run.result,
                Err(Error::Interrupted {
                    partial_text: Some("Draft stopped".into()),
                    reason: "Stop".into(),
                })
            );
        })
        .await;
    }

    #[tokio::test]
    async fn interrupt_while_awaiting_approval_declines_then_cancels_the_prompt() {
        with_peer("interrupt", async |provider| {
            let (req, mut inbox) = with_bridge(ChatAutonomyMode::ApprovalRequired);
            let stop = async {
                let Some(Approval::Requested(_, mut decision)) = inbox.recv().await else {
                    panic!("expected pending approval");
                };
                let err = provider
                    .steer_turn(&req.session_id, &req.turn_id, "Revise")
                    .await
                    .unwrap_err();
                assert_eq!(
                    err,
                    Error::Unavailable {
                        reason: "cannot steer while awaiting approval".into(),
                        retryable: true,
                    }
                );
                provider
                    .interrupt_turn(&req.session_id, &req.turn_id, "Stop")
                    .await
                    .unwrap();
                assert!(
                    matches!(inbox.recv().await, Some(Approval::Cancelled(id)) if id == card())
                );
                decision.closed().await;
            };
            let (run, ()) = tokio::join!(turn(provider, &req), stop);
            assert_eq!(
                run.result,
                Err(Error::Interrupted {
                    partial_text: Some("Stopped".into()),
                    reason: "Stop".into()
                })
            );
            assert_eq!(
                run.events,
                [
                    Event::ApprovalResolved {
                        decision_card_id: Some(card()),
                        approved: false,
                        resolution: "cancelled".into(),
                        reason: Some("approval cancelled because turn was interrupted".into()),
                    },
                    delta("Stopped"),
                ]
            );
        })
        .await;
    }

    #[tokio::test]
    async fn unexpected_child_exit_mid_prompt_is_retryable() {
        with_peer("exit", async |provider| {
            let run = turn(provider, &request(1, None)).await;
            assert_eq!(run.events, [delta("Before exit")]);
            assert_eq!(
                run.result,
                Err(Error::Unavailable {
                    reason: "antigravity ACP process closed before turn completed".into(),
                    retryable: true
                })
            );
        })
        .await;
    }
}

mod cursor {
    use axum::{
        Json, Router,
        body::Bytes,
        http::{Method, StatusCode, Uri},
        response::{IntoResponse, Response},
    };
    use dispatch_server::runtime::{
        CursorCloudAdapterConfig, CursorCloudChatProvider, RuntimeSecret,
    };
    use tokio::sync::oneshot;

    use super::*;

    const AGENT: &str = "/v0/agents/agent-a";
    const CONVERSATION: &str = "/v0/agents/agent-a/conversation";
    const FOLLOWUP: &str = "/v0/agents/agent-a/followup";

    struct Call {
        method: Method,
        uri: Uri,
        body: Bytes,
        reply: oneshot::Sender<Response>,
    }

    struct Api(mpsc::UnboundedReceiver<Call>);

    impl Api {
        async fn expect(&mut self, method: Method, path: &str) -> Call {
            let call = self.0.recv().await.expect("HTTP server stopped");
            assert_eq!(call.method, method, "unexpected request to {}", call.uri);
            assert_eq!(call.uri, path);
            call
        }

        async fn get(&mut self, path: &str, response: Value) {
            let call = self.expect(Method::GET, path).await;
            call.reply.send(Json(response).into_response()).unwrap();
        }

        async fn post(&mut self, path: &str, response: impl IntoResponse) -> Value {
            let call = self.expect(Method::POST, path).await;
            let body = serde_json::from_slice(&call.body).unwrap();
            call.reply.send(response.into_response()).unwrap();
            body
        }
    }

    async fn with_api(exercise: impl AsyncFnOnce(&CursorCloudChatProvider, &mut Api)) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let provider = CursorCloudChatProvider::new(CursorCloudAdapterConfig::new(
            format!("http://{}", listener.local_addr().unwrap()),
            RuntimeSecret::new("offline-test-key"),
        ))
        .unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let app = Router::new().fallback(move |method: Method, uri: Uri, body: Bytes| {
            let tx = tx.clone();
            async move {
                let (reply, pending) = oneshot::channel();
                tx.send(Call {
                    method,
                    uri,
                    body,
                    reply,
                })
                .unwrap();
                pending
                    .await
                    .unwrap_or_else(|_| StatusCode::SERVICE_UNAVAILABLE.into_response())
            }
        });
        let mut api = Api(rx);
        tokio::select! {
            result = axum::serve(listener, app) => panic!("HTTP server exited: {result:?}"),
            result = timeout(BUDGET, exercise(&provider, &mut api)) => result.expect("Cursor exchange stalled"),
        }
        assert!(api.0.is_empty(), "unexpected extra Cursor request");
    }

    #[tokio::test]
    async fn launch_then_followup_waits_for_a_new_assistant_watermark() {
        with_api(async |provider, api| {
            let first = request(1, None);
            let messages = json!([
                {"type": "user_message", "id": "u1", "text": "Question 1"},
                {"type": "assistant_message", "id": "a1", "text": "First"}
            ]);
            let finished = json!({"id": "agent-a", "status": "FINISHED", "summary": "Old summary"});
            let launch = async {
                let body = api.post("/v0/agents", Json(finished.clone())).await;
                assert_eq!(
                    body["source"],
                    json!({"repository": "https://github.com/example/project", "ref": "main"})
                );
                assert_eq!(body["target"]["autoCreatePr"], false);
                assert!(
                    body["prompt"]["text"]
                        .as_str()
                        .unwrap()
                        .ends_with(&first.prompt)
                );
                api.get(CONVERSATION, json!({"messages": messages})).await;
            };
            let (run, ()) = tokio::join!(turn(provider, &first), launch);
            let handle = run.completed("First", &[delta("First")]);
            assert_eq!(
                handle,
                json!({
                    "provider": "cursor_cloud", "agent_id": "agent-a",
                    "repository": "example/project", "base_ref": "main",
                    "last_assistant_message_id": "a1", "assistant_message_count": 1, "message_count": 2
                })
            );

            let second = request(2, Some(handle.clone()));
            let followup = async {
                let body = api.post(FOLLOWUP, Json(finished.clone())).await;
                assert!(body.get("source").is_none());
                assert!(
                    body["prompt"]["text"]
                        .as_str()
                        .unwrap()
                        .ends_with(&second.prompt)
                );
                // The first FINISHED snapshot still belongs to the previous turn.
                api.get(CONVERSATION, json!({"messages": messages})).await;
                api.get(AGENT, finished.clone()).await;
                let mut updated = messages.as_array().unwrap().clone();
                updated.push(json!({"type": "user_message", "id": "u2", "text": "Question 2"}));
                api.get(CONVERSATION, json!({"messages": updated})).await;
                api.get(AGENT, finished).await;
                updated.push(json!({"type": "assistant_message", "id": "a2", "text": "Second"}));
                api.get(CONVERSATION, json!({"messages": updated})).await;
            };
            let (run, ()) = tokio::join!(turn(provider, &second), followup);
            let next = run.completed("Second", &[delta("Second")]);
            let mut expected = handle;
            expected["last_assistant_message_id"] = json!("a2");
            expected["assistant_message_count"] = json!(2);
            expected["message_count"] = json!(4);
            assert_eq!(next, expected);

            let third = request(3, Some(next));
            let gone = async {
                api.post(FOLLOWUP, StatusCode::GONE).await;
            };
            let (run, ()) = tokio::join!(turn(provider, &third), gone);
            run.expired("followup HTTP 410");
        })
        .await;
    }

    #[tokio::test]
    async fn interrupt_stops_the_agent_during_an_outstanding_status_poll() {
        with_api(async |provider, api| {
            let req = request(1, None);
            let stop = async {
                api.post(
                    "/v0/agents",
                    Json(json!({"id": "agent-a", "status": "RUNNING"})),
                )
                .await;
                // Withhold the poll response until /stop arrives so cancellation has to
                // break an in-flight request, independent of the poll interval.
                let pending = api.expect(Method::GET, AGENT).await;
                provider
                    .interrupt_turn(&req.session_id, &req.turn_id, "Stop")
                    .await
                    .unwrap();
                let stop = api.expect(Method::POST, "/v0/agents/agent-a/stop").await;
                stop.reply
                    .send(StatusCode::NO_CONTENT.into_response())
                    .unwrap();
                drop(pending);
            };
            let (run, ()) = tokio::join!(turn(provider, &req), stop);
            assert!(run.events.is_empty());
            assert_eq!(
                run.result,
                Err(Error::Interrupted {
                    partial_text: None,
                    reason: "interrupted by owner".into()
                })
            );
        })
        .await;
    }
}
