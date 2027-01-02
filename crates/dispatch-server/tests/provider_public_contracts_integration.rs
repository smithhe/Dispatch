//! Offline contracts at the public provider boundary. Only the upstream peers are scripted.
//! Each test owns its sockets or child process. Protocol messages drive all synchronization.

use std::{sync::Arc, time::Duration};

use async_trait::async_trait;
use dispatch_core::{
    ActionType, AgentId, ChatAutonomyMode, ChatSessionId, ChatTurnId, DecisionCardId, OrgId,
    RuntimeKind,
};
use dispatch_server::runtime::{
    CancelApprovalOutcome, ChatApprovalBridge, ChatApprovalDecision, ChatApprovalRequest,
    ChatProviderError as Error, ChatProviderTurnOutput, ChatProviderTurnRequest as Request,
    ChatSessionCompactRequest, ChatTurnEvent as Event, HarnessCapabilities, HarnessProvider,
    HarnessProviderDescriptor, PendingChatApproval, RuntimeSecret,
};
use serde_json::{Value, json};
use tokio::{
    net::TcpListener,
    sync::{mpsc, oneshot},
    time::timeout,
};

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

// The presence of a persisted handle does not imply it can be reused.
#[derive(Clone, Copy)]
enum Start {
    Fresh,
    Resumed,
    NotEmitted,
}

fn compact_request() -> ChatSessionCompactRequest {
    let req = request(1, None);
    ChatSessionCompactRequest {
        org_id: req.org_id,
        session_id: req.session_id,
        existing_handle: json!({"provider": "codex", "thread_id": "old", "has_mcp": false}),
        working_directory: None,
        timeout: BUDGET,
    }
}

const STREAMING_CAPABILITIES: HarnessCapabilities = HarnessCapabilities {
    supports_streaming: true,
    supports_session_resume: true,
    supports_mcp: true,
    supports_steer: true,
    supports_interrupt: true,
    supports_worktree_edits: true,
    supports_native_compact: false,
};

async fn check_contract(
    configured: &dyn HarnessProvider,
    unconfigured: &dyn HarnessProvider,
    mut expected: HarnessProviderDescriptor,
) {
    for provider in [configured, unconfigured] {
        assert_eq!(provider.runtime_kind(), expected.runtime_kind);
        assert_eq!(provider.descriptor(), expected);
        assert_eq!(provider.capabilities(), expected.capabilities);
        if !expected.capabilities.supports_native_compact {
            assert_eq!(
                provider.compact_session(compact_request()).await,
                Err(Error::UnsupportedCapability("compact_session"))
            );
        }
        expected.configured = false;
    }
    let run = turn(unconfigured, &request(1, None), Start::NotEmitted).await;
    assert_eq!(run.result, Err(Error::Unconfigured));
}

async fn assert_inactive(
    provider: &dyn HarnessProvider,
    session: &ChatSessionId,
    turn: &ChatTurnId,
) {
    assert_eq!(
        provider.interrupt_turn(session, turn, "Wrong target").await,
        Err(Error::TurnNotRunning)
    );
    let expected = if provider.descriptor().provider_id == "cursor-cloud-agents" {
        Error::UnsupportedCapability("cursor cloud provider does not support mid-turn steer")
    } else {
        Error::TurnNotRunning
    };
    assert_eq!(
        provider.steer_turn(session, turn, "Wrong target").await,
        Err(expected)
    );
}

async fn check_other_ids(provider: &dyn HarnessProvider, req: &Request) {
    assert_inactive(
        provider,
        &req.session_id,
        &ChatTurnId::new("turn_other").unwrap(),
    )
    .await;
    assert_inactive(
        provider,
        &ChatSessionId::new("chat_other").unwrap(),
        &req.turn_id,
    )
    .await;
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

async fn turn(provider: &dyn HarnessProvider, req: &Request, start: Start) -> Turn {
    observe_turn(provider, req, start, async |_| {}).await
}

async fn observe_turn(
    provider: &dyn HarnessProvider,
    req: &Request,
    start: Start,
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
    assert_inactive(provider, &req.session_id, &req.turn_id).await;
    match start {
        Start::NotEmitted => {
            assert!(result.is_err(), "expected a failure before TurnStarted");
            assert!(
                events.is_empty(),
                "unexpected events before failure: {events:?}"
            );
        }
        Start::Fresh | Start::Resumed => {
            let expected = Event::TurnStarted {
                runtime_kind: provider.runtime_kind(),
                model: req.model.clone(),
                resumed_session: matches!(start, Start::Resumed),
            };
            assert_eq!(events.first(), Some(&expected), "turn result: {result:?}");
            events.remove(0);
        }
    }
    Turn { result, events }
}

enum Approval {
    Requested(ChatApprovalRequest, oneshot::Sender<ChatApprovalDecision>),
    Cancelled {
        id: DecisionCardId,
        resolution: String,
        reason: String,
    },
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
        resolution: &str,
        reason: &str,
    ) -> CancelApprovalOutcome {
        self.0
            .send(Approval::Cancelled {
                id: id.clone(),
                resolution: resolution.into(),
                reason: reason.into(),
            })
            .unwrap();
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

enum OwnerAction {
    Approve,
    Reject,
    Interrupt,
}

const CANCEL_REASON: &str = "approval cancelled because turn was interrupted";

fn cancelled_approval() -> Event {
    Event::ApprovalResolved {
        decision_card_id: Some(card()),
        approved: false,
        resolution: "cancelled".into(),
        reason: Some(CANCEL_REASON.into()),
    }
}

async fn approval_turn(
    provider: &dyn HarnessProvider,
    req: &Request,
    mut inbox: mpsc::UnboundedReceiver<Approval>,
    action: OwnerAction,
) -> Turn {
    let run = turn(provider, req, Start::Fresh);
    tokio::pin!(run);
    // The request holds a sender even after the provider exits. Race the turn so
    // an early peer failure reports its cause instead of timing out on recv().
    let message = tokio::select! {
        message = inbox.recv() => message,
        early = &mut run => panic!("turn ended before requesting approval: {:?}", early.result),
    };
    let Some(Approval::Requested(edit, decision)) = message else {
        panic!("expected a pending approval");
    };
    assert_eq!(edit.action, ActionType::PushCode);
    assert!(edit.summary.contains("Edit README"), "{edit:?}");
    assert_eq!(edit.repository, req.repository);

    let outcome = match action {
        OwnerAction::Approve | OwnerAction::Reject => {
            let answer = if matches!(action, OwnerAction::Approve) {
                ChatApprovalDecision::Approved {
                    decision_card_id: card(),
                    resolution: "approved".into(),
                }
            } else {
                ChatApprovalDecision::Rejected {
                    decision_card_id: Some(card()),
                    resolution: "rejected".into(),
                    reason: Some("Keep the file unchanged".into()),
                }
            };
            decision.send(answer).unwrap();
            run.await
        }
        OwnerAction::Interrupt => {
            let stop = async {
                assert_eq!(
                    provider
                        .steer_turn(&req.session_id, &req.turn_id, "Revise")
                        .await,
                    Err(Error::Unavailable {
                        reason: "cannot steer while awaiting approval".into(),
                        retryable: true,
                    })
                );
                provider
                    .interrupt_turn(&req.session_id, &req.turn_id, "Stop")
                    .await
                    .unwrap();
            };
            let (outcome, ()) = tokio::join!(run, stop);
            let Ok(Approval::Cancelled {
                id,
                resolution,
                reason,
            }) = inbox.try_recv()
            else {
                panic!("pending approval was not cancelled");
            };
            assert_eq!(id, card());
            assert_eq!(resolution, "cancelled");
            assert_eq!(reason, CANCEL_REASON);
            assert!(decision.is_closed());
            outcome
        }
    };
    assert!(inbox.is_empty(), "unexpected extra approval");
    outcome
}

mod codex {
    use dispatch_server::runtime::{
        ChatSessionCompactOutput, CodexAdapterConfig, CodexChatProvider,
    };
    use futures_util::{SinkExt, StreamExt};
    use tokio::net::TcpStream;
    use tokio_tungstenite::{WebSocketStream, accept_async, tungstenite::Message};

    use super::*;

    // Bound both sides, including control acknowledgements, channel closure and teardown.
    // Polling the script here also propagates peer assertion failures directly to the test.
    async fn scripted<T>(operation: impl Future<Output = T>, peer: impl Future<Output = ()>) -> T {
        timeout(BUDGET, async { tokio::join!(operation, peer).0 })
            .await
            .expect("provider or scripted peer stalled")
    }

    const TOKEN: &str = "offline-codex-token";

    fn workspace() -> String {
        std::env::current_dir().unwrap().to_str().unwrap().into()
    }

    fn plan_request(seq: i64, handle: Option<Value>) -> Request {
        let mut req = request(seq, handle);
        // Bound read-only threads receive their cwd at thread/start.
        req.working_directory = Some(workspace());
        req
    }

    async fn fixture() -> (CodexChatProvider, TcpListener) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let mut cfg = CodexAdapterConfig::new(format!("ws://{}", listener.local_addr().unwrap()));
        cfg.auth_token = Some(RuntimeSecret::new(TOKEN));
        (CodexChatProvider::new(cfg).unwrap(), listener)
    }

    #[tokio::test]
    async fn advertises_native_compaction_and_requires_configuration() {
        let (provider, _listener) = fixture().await;
        let unconfigured = CodexChatProvider::unconfigured();
        check_contract(
            &provider,
            &unconfigured,
            HarnessProviderDescriptor {
                runtime_kind: RuntimeKind::Codex,
                provider_id: "codex-app-server".into(),
                display_name: "Codex".into(),
                configured: true,
                models: vec!["gpt-5.3-codex".into(), "o3".into()],
                capabilities: HarnessCapabilities {
                    supports_native_compact: true,
                    ..STREAMING_CAPABILITIES
                },
            },
        )
        .await;
        assert_eq!(
            unconfigured.compact_session(compact_request()).await,
            Err(Error::Unconfigured)
        );
    }

    fn assert_read_only(params: &Value) {
        assert_eq!(params["sandbox"], "read-only");
        assert_eq!(params["approvalPolicy"], "untrusted");
    }

    fn cwd(params: &Value) -> &str {
        params["cwd"]
            .as_str()
            .filter(|path| !path.trim().is_empty())
            .expect("missing cwd")
    }

    struct Peer(WebSocketStream<TcpStream>);

    impl Peer {
        async fn connect(listener: &TcpListener, compaction: bool) -> Self {
            let (stream, _) = listener.accept().await.unwrap();
            let mut peer = Self(accept_async(stream).await.unwrap());
            let init = peer.read("initialize").await;
            let capabilities = &init["params"]["capabilities"];
            if compaction {
                assert_eq!(capabilities["experimentalApi"], true);
            } else {
                assert!(capabilities.get("experimentalApi").is_none(), "{init}");
            }
            peer.reply(&init, json!({})).await;
            assert!(peer.read("initialized").await.get("id").is_none());
            peer
        }

        async fn frame(&mut self) -> Value {
            let frame = self.0.next().await.unwrap().unwrap();
            let rpc: Value = serde_json::from_str(frame.to_text().unwrap()).unwrap();
            assert_eq!(rpc["jsonrpc"], "2.0");
            rpc
        }

        async fn read(&mut self, method: &str) -> Value {
            let rpc = self.frame().await;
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

        async fn error(&mut self, request: &Value, code: i64, message: &str) {
            self.send(json!({
                "jsonrpc": "2.0", "id": request["id"],
                "error": {"code": code, "message": message}
            }))
            .await;
        }

        async fn notify(&mut self, method: &str, params: Value) {
            self.send(json!({"jsonrpc": "2.0", "method": method, "params": params}))
                .await;
        }

        async fn start(listener: &TcpListener, req: &Request, resumed: bool) -> Self {
            let mut peer = Self::connect(listener, false).await;
            let thread = if resumed {
                let resume = peer.read("thread/resume").await;
                assert_eq!(resume["params"]["threadId"], "thread-a");
                resume
            } else {
                let new = peer.read("thread/start").await;
                assert_eq!(new["params"]["ephemeral"], false);
                new
            };
            let params = &thread["params"];
            if req.effective_autonomy == ChatAutonomyMode::PlanReadOnly {
                assert_read_only(params);
                if resumed {
                    // A normal resume inherits the directory bound at thread/start.
                    let handle = req.existing_handle.as_ref().unwrap();
                    assert_eq!(cwd(handle), req.working_directory.as_deref().unwrap());
                    if params.get("cwd").is_some() {
                        assert_eq!(cwd(params), cwd(handle));
                    }
                } else {
                    assert_eq!(cwd(params), req.working_directory.as_deref().unwrap());
                }
            } else {
                assert_eq!(params["sandbox"], "read-only");
                assert_eq!(params["approvalPolicy"], "on-request");
                assert!(std::path::Path::new(cwd(params)).is_dir());
            }
            peer.reply(&thread, json!({"thread": {"id": "thread-a"}}))
                .await;
            let start = peer.read("turn/start").await;
            let params = &start["params"];
            assert_eq!(params["threadId"], "thread-a");
            assert_eq!(params["approvalPolicy"], thread["params"]["approvalPolicy"]);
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

        async fn request_edit(&mut self, expected: &str) {
            self.send(json!({
                "jsonrpc": "2.0", "id": "edit-1", "method": "item/fileChange/requestApproval",
                "params": {
                    "threadId": "thread-a", "turnId": "remote-turn",
                    "itemId": "change-1", "reason": "Edit README"
                }
            }))
            .await;
            assert_eq!(
                self.frame().await,
                json!({
                    "jsonrpc": "2.0", "id": "edit-1", "result": {"decision": expected}
                })
            );
        }

        async fn interrupt(&mut self) {
            let stop = self.read("turn/interrupt").await;
            assert_eq!(
                stop["params"],
                json!({
                    "threadId": "thread-a", "turnId": "remote-turn", "reason": "Stop"
                })
            );
            self.reply(&stop, json!({})).await;
            self.finish("remote-turn", "interrupted").await;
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
        let first = plan_request(1, None);
        let run = scripted(turn(&provider, &first, Start::Fresh), async {
            let mut peer = Peer::start(&listener, &first, false).await;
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

        let second = plan_request(2, Some(handle.clone()));
        let resumed = scripted(turn(&provider, &second, Start::Resumed), async {
            let mut peer = Peer::start(&listener, &second, true).await;
            peer.notify("item/agentMessage/delta", json!({"delta": "Again"}))
                .await;
            peer.finish("remote-turn", "completed").await;
        })
        .await;
        assert_eq!(resumed.completed("Again", &[delta("Again")]), handle);

        let third = plan_request(3, Some(handle));
        scripted(turn(&provider, &third, Start::NotEmitted), async {
            let mut peer = Peer::connect(&listener, false).await;
            let resume = peer.read("thread/resume").await;
            assert_eq!(resume["params"]["threadId"], "thread-a");
            assert_read_only(&resume["params"]);
            peer.error(&resume, -32000, "Thread not found: thread-a")
                .await;
        })
        .await
        .expired("Thread not found: thread-a");
    }

    #[tokio::test]
    async fn steer_and_interrupt_correlate_to_the_remote_turn() {
        let (provider, listener) = fixture().await;
        let req = plan_request(1, None);
        let run = observe_turn(&provider, &req, Start::Fresh, async |event| {
            if event == &delta("Draft") {
                check_other_ids(&provider, &req).await;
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
            let mut peer = Peer::start(&listener, &req, false).await;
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
            peer.interrupt().await;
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

    #[tokio::test]
    async fn changing_any_thread_scope_field_forces_a_fresh_start() {
        let (provider, listener) = fixture().await;
        let first = plan_request(1, None);
        let original = scripted(turn(&provider, &first, Start::Fresh), async {
            let mut peer = Peer::start(&listener, &first, false).await;
            peer.notify("item/agentMessage/delta", json!({"delta": "First"}))
                .await;
            peer.finish("remote-turn", "completed").await;
        })
        .await
        .completed("First", &[delta("First")]);

        for (key, stale) in [
            ("autonomy", json!("approval_required")),
            ("cwd", json!("other-workspace")),
            ("has_mcp", json!(true)),
            ("comms_room_scoped", json!(true)),
        ] {
            let mut handle = original.clone();
            assert_ne!(handle[key], stale);
            handle[key] = stale;
            let req = plan_request(2, Some(handle));
            let run = scripted(turn(&provider, &req, Start::Fresh), async {
                let mut peer = Peer::start(&listener, &req, false).await;
                peer.notify("item/agentMessage/delta", json!({"delta": key}))
                    .await;
                peer.finish("remote-turn", "completed").await;
            })
            .await;
            assert_eq!(run.completed(key, &[delta(key)]), original, "{key}");
        }
    }

    #[tokio::test]
    async fn auth_token_is_redacted_from_deltas_final_text_and_failed_turns() {
        let (provider, listener) = fixture().await;
        let req = plan_request(1, None);
        let run = scripted(turn(&provider, &req, Start::Fresh), async {
            let mut peer = Peer::start(&listener, &req, false).await;
            peer.notify(
                "item/agentMessage/delta",
                json!({"delta": format!("draft {TOKEN}")}),
            )
            .await;
            peer.notify(
                "turn/completed",
                json!({
                    "threadId": "thread-a",
                    "turn": {"id": "remote-turn", "status": "completed"},
                    "finalText": format!("final {TOKEN}")
                }),
            )
            .await;
        })
        .await;
        run.completed("final [REDACTED]", &[delta("draft [REDACTED]")]);

        let failed = scripted(turn(&provider, &req, Start::Fresh), async {
            let mut peer = Peer::start(&listener, &req, false).await;
            peer.notify(
                "turn/completed",
                json!({
                    "threadId": "thread-a", "turn": {"id": "remote-turn", "status": "failed"},
                    "error": format!("failed with {TOKEN}")
                }),
            )
            .await;
        })
        .await;
        assert!(failed.events.is_empty());
        assert_eq!(
            failed.result,
            Err(Error::Unavailable {
                reason: "failed with [REDACTED]".into(),
                retryable: true,
            })
        );
    }

    #[tokio::test]
    async fn read_only_declines_the_edit_without_consulting_the_bridge() {
        let (provider, listener) = fixture().await;
        let (mut req, inbox) = with_bridge(ChatAutonomyMode::PlanReadOnly);
        req.working_directory = Some(workspace());
        let run = scripted(turn(&provider, &req, Start::Fresh), async {
            let mut peer = Peer::start(&listener, &req, false).await;
            peer.request_edit("decline").await;
            peer.notify("item/agentMessage/delta", json!({"delta": "Skipped"}))
                .await;
            peer.finish("remote-turn", "completed").await;
        })
        .await;
        assert!(inbox.is_empty());
        run.completed(
            "Skipped",
            &[
                Event::ApprovalResolved {
                    decision_card_id: None,
                    approved: false,
                    resolution: "declined_read_only".into(),
                    reason: Some("approval request blocked under plan_read_only autonomy".into()),
                },
                delta("Skipped"),
            ],
        );
    }

    #[tokio::test]
    async fn approval_required_forwards_the_owner_decision_to_the_requesting_peer() {
        let (provider, listener) = fixture().await;
        for (action, expected) in [
            (OwnerAction::Approve, "accept"),
            (OwnerAction::Reject, "decline"),
        ] {
            let (req, inbox) = with_bridge(ChatAutonomyMode::ApprovalRequired);
            let run = scripted(approval_turn(&provider, &req, inbox, action), async {
                let mut peer = Peer::start(&listener, &req, false).await;
                peer.request_edit(expected).await;
                peer.notify("item/agentMessage/delta", json!({"delta": "Done"}))
                    .await;
                peer.finish("remote-turn", "completed").await;
            })
            .await;
            run.completed("Done", &[delta("Done")]);
        }
    }

    #[tokio::test]
    async fn pending_approval_rejects_steer_and_interrupt_cancels_the_card() {
        let (provider, listener) = fixture().await;
        let (req, inbox) = with_bridge(ChatAutonomyMode::ApprovalRequired);
        let run = scripted(
            approval_turn(&provider, &req, inbox, OwnerAction::Interrupt),
            async {
                let mut peer = Peer::start(&listener, &req, false).await;
                peer.request_edit("decline").await;
                peer.interrupt().await;
            },
        )
        .await;
        assert_eq!(run.events, [cancelled_approval()]);
        assert_eq!(
            run.result,
            Err(Error::Interrupted {
                partial_text: None,
                reason: "turn interrupted".into(),
            })
        );
    }

    async fn compaction_resume(listener: &TcpListener) -> (Peer, Value) {
        let mut peer = Peer::connect(listener, true).await;
        let resume = peer.read("thread/resume").await;
        assert_eq!(resume["params"]["threadId"], "old");
        assert_read_only(&resume["params"]);
        assert!(std::path::Path::new(cwd(&resume["params"])).is_dir());
        (peer, resume)
    }

    #[tokio::test]
    async fn compaction_reports_expiry_when_resume_cannot_find_the_thread() {
        let (provider, listener) = fixture().await;
        let result = scripted(provider.compact_session(compact_request()), async {
            let (mut peer, resume) = compaction_resume(&listener).await;
            peer.error(&resume, -32000, "Thread not found: old").await;
        })
        .await;
        assert_eq!(
            result,
            Err(Error::HandleExpired {
                reason: "Thread not found: old".into()
            })
        );
    }

    async fn compact(
        script: impl AsyncFnOnce(&mut Peer, Value),
    ) -> Result<ChatSessionCompactOutput, Error> {
        let (provider, listener) = fixture().await;
        let compact = provider.compact_session(compact_request());
        scripted(compact, async {
            let (mut peer, resume) = compaction_resume(&listener).await;
            peer.reply(&resume, json!({"thread": {"id": "thread-a"}}))
                .await;
            let start = peer.read("thread/compact/start").await;
            assert_eq!(start["params"]["threadId"], "thread-a");
            script(&mut peer, start).await;
        })
        .await
    }

    #[tokio::test]
    async fn compaction_distinguishes_unsupported_expired_and_failed_turns() {
        let unsupported = compact(async |peer, start| {
            peer.error(&start, -32601, "Method not found").await;
        })
        .await;
        assert_eq!(
            unsupported,
            Err(Error::UnsupportedCapability("thread/compact/start"))
        );

        let expired = compact(async |peer, start| {
            peer.error(&start, -32002, "Thread not found").await;
        })
        .await;
        assert_eq!(
            expired,
            Err(Error::HandleExpired {
                reason: "Thread not found".into()
            })
        );

        let failed = compact(async |peer, start| {
            peer.reply(&start, json!({"turnId": "compact"})).await;
            peer.notify(
                "turn/completed",
                json!({
                    "threadId": "thread-a",
                    "turn": {
                        "id": "compact", "status": "failed",
                        "error": {"message": format!("compact failed {TOKEN}")}
                    }
                }),
            )
            .await;
        })
        .await;
        assert_eq!(
            failed,
            Err(Error::Unavailable {
                reason: "compact failed [REDACTED]".into(),
                retryable: true,
            })
        );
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
            // Both samples precede the acknowledgement. Only the later sample should win.
            peer.usage("compact", 700).await;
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

#[cfg(unix)]
mod acp {
    use std::path::PathBuf;

    use dispatch_server::runtime::AcpChatProvider;
    use dispatch_server::writing::AcpHarnessConfig;

    use super::*;

    async fn with_peer(scenario: &str, exercise: impl AsyncFnOnce(&AcpChatProvider)) {
        // Use the production pipe transport and its isolated working directory.
        // -I -S keeps local Python configuration and installed packages out of the peer.
        let config = AcpHarnessConfig {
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
        };
        let provider = if matches!(scenario, "cursor" | "invalid-model") {
            AcpChatProvider::cursor_local(config)
        } else {
            AcpChatProvider::antigravity(config)
        }
        .unwrap();
        timeout(BUDGET, async {
            exercise(&provider).await;
            provider.evict_all_sessions().await;
        })
        .await
        .expect("ACP exchange or teardown stalled");
    }

    #[tokio::test]
    async fn both_local_harnesses_advertise_streaming_without_compaction() {
        with_peer("pool", async |provider| {
            check_contract(
                provider,
                &AcpChatProvider::antigravity_unconfigured(),
                HarnessProviderDescriptor {
                    runtime_kind: RuntimeKind::Antigravity,
                    provider_id: "antigravity-acp".into(),
                    display_name: "Antigravity ACP".into(),
                    configured: true,
                    models: vec!["gemini-2.5-pro".into(), "gemini-2.5-flash".into()],
                    capabilities: STREAMING_CAPABILITIES,
                },
            )
            .await;
        })
        .await;
        with_peer("cursor", async |provider| {
            check_contract(
                provider,
                &AcpChatProvider::cursor_local_unconfigured(),
                HarnessProviderDescriptor {
                    runtime_kind: RuntimeKind::CursorCloud,
                    provider_id: "cursor-acp".into(),
                    display_name: "Cursor Local ACP".into(),
                    configured: true,
                    models: vec!["auto".into(), "claude-4.5-sonnet".into(), "gpt-5".into()],
                    capabilities: STREAMING_CAPABILITIES,
                },
            )
            .await;
        })
        .await;
    }

    #[tokio::test]
    async fn cursor_local_authenticates_selects_model_and_streams_tools_and_usage() {
        with_peer("cursor", async |provider| {
            let mut req = request(1, None);
            req.model = Some("gpt-5".into());
            let run = turn(provider, &req, Start::Fresh).await;
            assert_eq!(run.result.as_ref().unwrap().model, req.model);
            let handle = run.completed(
                "Ready",
                &[
                    Event::ToolCallStarted {
                        call_id: "read-7".into(),
                        tool_name: "Read README".into(),
                        summary: Some("Read README".into()),
                    },
                    Event::ToolCallCompleted {
                        call_id: "read-7".into(),
                        tool_name: "Read README".into(),
                        succeeded: true,
                        summary: Some("Read OK".into()),
                    },
                    Event::ContextUsageUpdated {
                        used_tokens: 321,
                        max_tokens: 8192,
                    },
                    delta("Ready"),
                ],
            );
            assert_eq!(handle["provider"], "cursor_acp");
            assert_eq!(handle["model"], "gpt-5");
        })
        .await;
    }

    #[tokio::test]
    async fn invalid_model_option_fails_before_start_without_retrying() {
        with_peer("invalid-model", async |provider| {
            let mut req = request(1, None);
            req.model = Some("gpt-5".into());
            let run = turn(provider, &req, Start::NotEmitted).await;
            assert_eq!(
                run.result,
                Err(Error::Unavailable {
                    reason: concat!(
                        "cursor ACP rejected requested model `gpt-5`: Invalid model value. ",
                        "Choose an available model in Agent Settings."
                    )
                    .into(),
                    retryable: false,
                })
            );
        })
        .await;
    }

    #[tokio::test]
    async fn refusal_is_a_non_retryable_prompt_failure() {
        with_peer("refusal", async |provider| {
            let run = turn(provider, &request(1, None), Start::Fresh).await;
            assert!(run.events.is_empty());
            assert_eq!(
                run.result,
                Err(Error::Unavailable {
                    reason: "antigravity ACP refused prompt".into(),
                    retryable: false,
                })
            );
        })
        .await;
    }

    // The peer reports its real process cwd. The logical handle remains unbound.
    async fn cwd_turn(provider: &AcpChatProvider, req: &Request, start: Start) -> (Value, PathBuf) {
        let run = turn(provider, req, start).await;
        let text = run.result.as_ref().unwrap().final_text.clone().unwrap();
        let handle = run.completed(&text, &[delta(&text)]);
        assert_eq!(handle.get("cwd"), Some(&Value::Null));
        let cwd = PathBuf::from(text);
        assert!(cwd.is_absolute() && cwd.is_dir(), "{cwd:?}");
        (handle, cwd)
    }

    #[tokio::test]
    async fn scope_mismatch_replaces_the_pooled_child_with_a_new_session() {
        for (key, stale) in [
            ("autonomy", json!("approval_required")),
            ("cwd", json!("other-workspace")),
            ("has_mcp", json!(true)),
        ] {
            with_peer("cwd", async |provider| {
                let (original, old_dir) = cwd_turn(provider, &request(1, None), Start::Fresh).await;
                let mut handle = original.clone();
                assert_ne!(handle[key], stale);
                handle[key] = stale.clone();
                let req = request(2, Some(handle));
                let (new, new_dir) = cwd_turn(provider, &req, Start::Fresh).await;
                assert_eq!(new, original, "{key}");
                assert_ne!(new_dir, old_dir, "{key}");
                assert!(!old_dir.try_exists().unwrap(), "stale {key} child retained");
            })
            .await;
        }
    }

    #[tokio::test]
    async fn evict_all_sessions_removes_every_pooled_working_directory() {
        with_peer("cwd", async |provider| {
            let first = request(1, None);
            let mut second = request(2, None);
            second.session_id = ChatSessionId::new("chat_other").unwrap();
            let (handle, a) = cwd_turn(provider, &first, Start::Fresh).await;
            let (_, b) = cwd_turn(provider, &second, Start::Fresh).await;
            assert_ne!(a, b);
            assert!(a.is_dir() && b.is_dir());
            provider.evict_all_sessions().await;
            for cwd in [a, b] {
                assert!(!cwd.try_exists().unwrap(), "retained sandbox: {cwd:?}");
            }
            turn(provider, &request(3, Some(handle)), Start::NotEmitted)
                .await
                .expired("Session expired");
        })
        .await;
    }

    #[tokio::test]
    async fn streams_then_reuses_the_live_process_until_eviction() {
        with_peer("pool", async |provider| {
            let first = request(1, None);
            let handle = turn(provider, &first, Start::Fresh)
                .await
                .completed("Hello there", &[delta("Hello "), delta("there")]);
            assert_eq!(handle["provider"], "antigravity");
            assert_eq!(handle["session_id"], "session-a");

            // Only the original process can answer the second prompt. Any cold load fails.
            let second = request(2, Some(handle.clone()));
            let resumed = turn(provider, &second, Start::Resumed)
                .await
                .completed("Still here", &[delta("Still here")]);
            assert_eq!(resumed, handle);
            provider
                .evict_session(&first.org_id, &first.session_id)
                .await;
            turn(provider, &request(3, Some(resumed)), Start::NotEmitted)
                .await
                .expired("Session expired");
        })
        .await;
    }

    #[tokio::test]
    async fn owner_approval_selects_allow_once_even_when_allow_always_is_first() {
        with_peer("permission", async |provider| {
            let (req, inbox) = with_bridge(ChatAutonomyMode::ApprovalRequired);
            let run = approval_turn(provider, &req, inbox, OwnerAction::Approve).await;
            // The child echoes the option ID from the actual JSON-RPC response.
            run.completed("one-edit", &[delta("one-edit")]);
        })
        .await;
    }

    #[tokio::test]
    async fn rejection_selects_reject_once() {
        with_peer("permission", async |provider| {
            let (req, inbox) = with_bridge(ChatAutonomyMode::ApprovalRequired);
            let run = approval_turn(provider, &req, inbox, OwnerAction::Reject).await;
            run.completed("decline", &[delta("decline")]);
        })
        .await;
    }

    #[tokio::test]
    async fn single_action_approval_cannot_grant_persistent_access() {
        with_peer("missing-once", async |provider| {
            let (req, inbox) = with_bridge(ChatAutonomyMode::ApprovalRequired);
            let run = approval_turn(provider, &req, inbox, OwnerAction::Approve).await;
            run.completed("decline", &[
                Event::ApprovalResolved {
                    decision_card_id: Some(card()),
                    approved: false,
                    resolution: "declined_missing_allow_once".into(),
                    reason: Some(concat!(
                        "persistent allow_always grants are not permitted for single-action ",
                        "approvals under approval_required autonomy"
                    ).into()),
                },
                delta("decline"),
            ]);
        })
        .await;
    }

    #[tokio::test]
    async fn read_only_declines_the_edit_without_consulting_the_bridge() {
        with_peer("permission", async |provider| {
            let (req, inbox) = with_bridge(ChatAutonomyMode::PlanReadOnly);
            let run = turn(provider, &req, Start::Fresh).await;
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
            let run = observe_turn(provider, &req, Start::Fresh, async |event| {
                if event == &delta("Draft") {
                    check_other_ids(provider, &req).await;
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
            let run = observe_turn(provider, &req, Start::Fresh, async |event| {
                if event == &delta("Draft") {
                    check_other_ids(provider, &req).await;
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
            let (req, inbox) = with_bridge(ChatAutonomyMode::ApprovalRequired);
            let run = approval_turn(provider, &req, inbox, OwnerAction::Interrupt).await;
            assert_eq!(
                run.result,
                Err(Error::Interrupted {
                    partial_text: Some("Stopped".into()),
                    reason: "Stop".into()
                })
            );
            assert_eq!(run.events, [cancelled_approval(), delta("Stopped")]);
        })
        .await;
    }

    #[tokio::test]
    async fn unexpected_child_exit_is_retryable_and_the_next_turn_loads_in_a_fresh_child() {
        with_peer("exit", async |provider| {
            let (handle, crashed_dir) = cwd_turn(provider, &request(1, None), Start::Fresh).await;
            let req = request(2, Some(handle.clone()));
            let run = turn(provider, &req, Start::Resumed).await;
            assert_eq!(run.events, [delta("Before exit")]);
            assert_eq!(
                run.result,
                Err(Error::Unavailable {
                    reason: "antigravity ACP process closed before turn completed".into(),
                    retryable: true
                })
            );
            assert!(!crashed_dir.try_exists().unwrap());
            let (loaded, fresh_dir) =
                cwd_turn(provider, &request(3, Some(handle.clone())), Start::Resumed).await;
            assert_eq!(loaded, handle);
            assert_ne!(fresh_dir, crashed_dir);
        })
        .await;
    }
}

mod cursor {
    use axum::{
        Json, Router,
        body::Bytes,
        http::{HeaderMap, Method, StatusCode, Uri, header::AUTHORIZATION},
        response::{IntoResponse, Response},
    };
    use dispatch_server::runtime::{CursorCloudAdapterConfig, CursorCloudChatProvider};

    use super::*;

    const API_KEY: &str = "offline-test-key";
    const AGENT: &str = "/v0/agents/agent-a";
    const CONVERSATION: &str = "/v0/agents/agent-a/conversation";
    const FOLLOWUP: &str = "/v0/agents/agent-a/followup";

    struct Call {
        method: Method,
        uri: Uri,
        headers: HeaderMap,
        body: Bytes,
        reply: oneshot::Sender<Response>,
    }

    struct Api(mpsc::UnboundedReceiver<Call>);

    impl Api {
        async fn expect(&mut self, method: Method, path: &str) -> Call {
            let call = self.0.recv().await.expect("HTTP server stopped");
            assert_eq!(call.method, method, "unexpected request to {}", call.uri);
            assert_eq!(call.uri, path);
            assert_eq!(
                call.headers[AUTHORIZATION], "Bearer offline-test-key",
                "{path}"
            );
            call
        }

        async fn get(&mut self, path: &str, response: Value) {
            let call = self.expect(Method::GET, path).await;
            call.reply.send(Json(response).into_response()).unwrap();
        }

        async fn stop(&mut self) {
            let stop = self.expect(Method::POST, "/v0/agents/agent-a/stop").await;
            stop.reply
                .send(StatusCode::NO_CONTENT.into_response())
                .unwrap();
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
            RuntimeSecret::new(API_KEY),
        ))
        .unwrap();
        let (tx, rx) = mpsc::unbounded_channel();
        let app = Router::new().fallback(
            move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| {
                let tx = tx.clone();
                async move {
                    let (reply, pending) = oneshot::channel();
                    if tx
                        .send(Call {
                            method,
                            uri,
                            headers,
                            body,
                            reply,
                        })
                        .is_err()
                    {
                        return StatusCode::SERVICE_UNAVAILABLE.into_response();
                    }
                    pending
                        .await
                        .unwrap_or_else(|_| StatusCode::SERVICE_UNAVAILABLE.into_response())
                }
            },
        );
        let mut api = Api(rx);
        tokio::select! {
            result = axum::serve(listener, app) => panic!("HTTP server exited: {result:?}"),
            result = timeout(BUDGET, exercise(&provider, &mut api)) => result.expect("Cursor exchange stalled"),
        }
        assert!(api.0.is_empty(), "unexpected extra Cursor request");
    }

    fn handle() -> Value {
        json!({
            "provider": "cursor_cloud", "agent_id": "agent-a",
            "repository": "example/project", "base_ref": "main"
        })
    }

    #[tokio::test]
    async fn advertises_polling_and_rejects_unsupported_operations() {
        with_api(async |provider, _api| {
            check_contract(
                provider,
                &CursorCloudChatProvider::unconfigured(),
                HarnessProviderDescriptor {
                    runtime_kind: RuntimeKind::CursorCloud,
                    provider_id: "cursor-cloud-agents".into(),
                    display_name: "Cursor Cloud".into(),
                    configured: true,
                    models: vec!["cursor-cloud-default".into()],
                    capabilities: HarnessCapabilities {
                        supports_streaming: false,
                        supports_session_resume: true,
                        supports_mcp: false,
                        supports_steer: false,
                        supports_interrupt: true,
                        supports_worktree_edits: false,
                        supports_native_compact: false,
                    },
                },
            )
            .await;
        })
        .await;
    }

    #[tokio::test]
    async fn a_different_repository_or_base_ref_launches_a_new_agent() {
        with_api(async |provider, api| {
            for (field, other) in [
                ("repository", "other/project"),
                ("base_ref", "other-branch"),
            ] {
                let mut old = handle();
                old[field] = json!(other);
                old["agent_id"] = json!("previous");
                let req = request(2, Some(old));
                let launch = async {
                    let finished = json!({"id": "agent-a", "status": "FINISHED"});
                    let body = api.post("/v0/agents", Json(finished)).await;
                    assert_eq!(
                        body["source"],
                        json!({"repository": "https://github.com/example/project", "ref": "main"})
                    );
                    let message = json!({
                        "type": "assistant_message", "id": "a1", "text": format!("reply {API_KEY}")
                    });
                    api.get(CONVERSATION, json!({"messages": [message]})).await;
                };
                let (run, ()) = tokio::join!(turn(provider, &req, Start::Fresh), launch);
                let fresh = run.completed("reply [REDACTED]", &[delta("reply [REDACTED]")]);
                assert_eq!(fresh["agent_id"], "agent-a");
                assert_eq!(fresh["repository"], "example/project");
                assert_eq!(fresh["base_ref"], "main");
            }
        })
        .await;
    }

    #[tokio::test]
    async fn matching_handle_without_agent_id_expires_without_a_request_or_event() {
        with_api(async |provider, _api| {
            let mut invalid = handle();
            invalid.as_object_mut().unwrap().remove("agent_id");
            turn(provider, &request(2, Some(invalid)), Start::NotEmitted)
                .await
                .expired("omitted valid agent_id");
        })
        .await;
    }

    #[tokio::test]
    async fn http_errors_preserve_retryability_and_redact_the_api_key_before_turn_start() {
        with_api(async |provider, api| {
            // Only follow-up conflicts are retryable. A busy agent is still valid.
            for (status, launch_retry, followup_retry) in [
                (StatusCode::BAD_REQUEST, false, false),
                (StatusCode::UNAUTHORIZED, false, false),
                (StatusCode::FORBIDDEN, false, false),
                (StatusCode::CONFLICT, false, true),
                (StatusCode::TOO_MANY_REQUESTS, true, true),
                (StatusCode::INTERNAL_SERVER_ERROR, true, true),
                (StatusCode::SERVICE_UNAVAILABLE, true, true),
            ] {
                for (path, existing, label, retryable) in [
                    (
                        FOLLOWUP,
                        Some(handle()),
                        "cursor cloud followup",
                        followup_retry,
                    ),
                    ("/v0/agents", None, "cursor cloud", launch_retry),
                ] {
                    let req = request(2, existing);
                    let error = (status, format!("upstream {API_KEY}"));
                    let (run, _) = tokio::join!(
                        turn(provider, &req, Start::NotEmitted),
                        api.post(path, error)
                    );
                    assert_eq!(
                        run.result,
                        Err(Error::Unavailable {
                            reason: format!(
                                "{label} HTTP {}: upstream [REDACTED]",
                                status.as_u16()
                            ),
                            retryable,
                        })
                    );
                }
            }
        })
        .await;
    }

    #[tokio::test]
    async fn failed_status_polls_stop_the_agent_and_preserve_retryability() {
        with_api(async |provider, api| {
            for (status, retryable) in [
                (StatusCode::FORBIDDEN, false),
                (StatusCode::TOO_MANY_REQUESTS, true),
                (StatusCode::BAD_GATEWAY, true),
            ] {
                let req = request(1, None);
                let peer = async {
                    let running = Json(json!({"id": "agent-a", "status": "RUNNING"}));
                    api.post("/v0/agents", running).await;
                    let poll = api.expect(Method::GET, AGENT).await;
                    let error = (status, format!("poll {API_KEY}"));
                    poll.reply.send(error.into_response()).unwrap();
                    api.stop().await;
                };
                let (run, ()) = tokio::join!(turn(provider, &req, Start::Fresh), peer);
                assert!(run.events.is_empty());
                assert_eq!(
                    run.result,
                    Err(Error::Unavailable {
                        reason: format!(
                            "cursor cloud poll HTTP {}: poll [REDACTED]",
                            status.as_u16()
                        ),
                        retryable,
                    })
                );
            }
        })
        .await;
    }

    #[tokio::test]
    async fn remote_failure_and_cancellation_have_distinct_terminal_errors() {
        with_api(async |provider, api| {
            for status in ["FAILED", "CANCELLED", "STOPPED"] {
                let req = request(1, None);
                let peer = async {
                    api.post(
                        "/v0/agents",
                        Json(json!({"id": "agent-a", "status": "RUNNING"})),
                    )
                    .await;
                    api.get(AGENT, json!({
                        "id": "agent-a", "status": status, "message": format!("remote {API_KEY}")
                    })).await;
                };
                let (run, ()) = tokio::join!(turn(provider, &req, Start::Fresh), peer);
                assert!(run.events.is_empty());
                let expected = if status == "FAILED" {
                    Error::Unavailable {
                        reason: "remote [REDACTED]".into(),
                        retryable: false,
                    }
                } else {
                    Error::Interrupted {
                        partial_text: Some("remote [REDACTED]".into()),
                        reason: format!("cursor cloud run {status}"),
                    }
                };
                assert_eq!(run.result, Err(expected));
            }
        })
        .await;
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
                let creating = json!({"id": "agent-a", "status": "CREATING"});
                let body = api.post("/v0/agents", Json(creating)).await;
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
                let poll = api.expect(Method::GET, AGENT).await;
                check_other_ids(provider, &first).await;
                let running = Json(json!({"id": "agent-a", "status": "RUNNING"}));
                poll.reply.send(running.into_response()).unwrap();
                api.get(AGENT, finished.clone()).await;
                api.get(CONVERSATION, json!({"messages": messages})).await;
            };
            let (run, ()) = tokio::join!(turn(provider, &first, Start::Fresh), launch);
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
            let (run, ()) = tokio::join!(turn(provider, &second, Start::Resumed), followup);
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
            let (run, ()) = tokio::join!(turn(provider, &third, Start::NotEmitted), gone);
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
                assert_eq!(
                    provider
                        .steer_turn(&req.session_id, &req.turn_id, "Revise")
                        .await,
                    Err(Error::UnsupportedCapability(
                        "cursor cloud provider does not support mid-turn steer"
                    ))
                );
                provider
                    .interrupt_turn(&req.session_id, &req.turn_id, "Stop")
                    .await
                    .unwrap();
                api.stop().await;
                drop(pending);
            };
            let (run, ()) = tokio::join!(turn(provider, &req, Start::Fresh), stop);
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
