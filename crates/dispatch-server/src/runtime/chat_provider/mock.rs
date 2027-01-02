//! Deterministic scripted [`MockHarnessProvider`] implementation for unit and integration tests.

use std::collections::{BTreeMap, HashMap, VecDeque};
use std::fmt;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use async_trait::async_trait;
use dispatch_core::{ChatAutonomyMode, ChatSessionId, ChatTurnId, OrgId, RuntimeKind};
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::time::timeout;

use super::contract::{ActiveTurnKey, HarnessProvider, MapEntryGuard};
use super::types::{
    ChatProviderError, ChatProviderTurnOutput, ChatProviderTurnRequest, ChatSessionCompactOutput,
    ChatSessionCompactRequest, ChatTurnEvent, HarnessCapabilities, HarnessProviderDescriptor,
};

type ActiveMockControls = Arc<StdMutex<HashMap<ActiveTurnKey, mpsc::UnboundedSender<MockControl>>>>;

/// Scripted per-turn outcome for [`MockHarnessProvider`].
#[derive(Clone)]
pub enum MockTurnBehavior {
    /// Emits `events`, optionally sleeps `delay`, and completes with `final_text` and `new_handle`.
    Complete {
        events: Vec<ChatTurnEvent>,
        final_text: String,
        model: Option<String>,
        new_handle: Option<Value>,
        delay: Duration,
    },
    /// Fails with [`ChatProviderError::HandleExpired`] so the engine exercises handle-recreation.
    ExpireHandleOnce { reason: String },
    /// Emits `initial_events`, waits until steered or interrupted (or `max_wait` elapses), and
    /// appends any received steer guidance or partial text on interrupt.
    WaitForControl {
        initial_events: Vec<ChatTurnEvent>,
        partial_text: String,
        max_wait: Duration,
        new_handle: Option<Value>,
    },
    /// Fails with [`ChatProviderError::Unavailable`].
    Fail { reason: String, retryable: bool },
}

/// Recorded call metadata captured by [`MockHarnessProvider`] for test assertions.
#[derive(Debug, Clone)]
pub struct RecordedMockTurnCall {
    pub session_id: ChatSessionId,
    pub turn_id: ChatTurnId,
    pub turn_seq: i64,
    pub prompt: String,
    pub effective_autonomy: ChatAutonomyMode,
    pub working_directory: Option<String>,
    pub existing_handle: Option<Value>,
    pub has_mcp_bridge: bool,
    pub mcp_extra_env: BTreeMap<String, String>,
}

/// Scripted native-compaction behavior for [`MockHarnessProvider`].
#[derive(Debug, Clone)]
pub enum MockCompactBehavior {
    Succeed(ChatSessionCompactOutput),
    Unsupported,
    HandleExpired { reason: String },
    Unavailable { reason: String, retryable: bool },
    Unconfigured,
}

/// Recorded invocation of [`MockHarnessProvider::compact_session`].
#[derive(Debug, Clone)]
pub struct RecordedMockCompactCall {
    pub org_id: OrgId,
    pub session_id: ChatSessionId,
    pub existing_handle: Value,
    pub working_directory: Option<String>,
}

enum MockControl {
    Steer(String),
    Interrupt(String),
}

/// Rich deterministic [`HarnessProvider`] implementation for integration and unit testing.
pub struct MockHarnessProvider {
    runtime_kind: RuntimeKind,
    capabilities: HarnessCapabilities,
    models: Vec<String>,
    script: Arc<StdMutex<VecDeque<MockTurnBehavior>>>,
    default_behavior: MockTurnBehavior,
    calls: Arc<StdMutex<Vec<RecordedMockTurnCall>>>,
    steers: Arc<StdMutex<Vec<(ChatSessionId, ChatTurnId, String)>>>,
    active_controls: ActiveMockControls,
    compact_script: Arc<StdMutex<VecDeque<MockCompactBehavior>>>,
    compact_calls: Arc<StdMutex<Vec<RecordedMockCompactCall>>>,
    evicted_sessions: Arc<StdMutex<Vec<(OrgId, ChatSessionId)>>>,
}

impl fmt::Debug for MockHarnessProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MockHarnessProvider")
            .field("runtime_kind", &self.runtime_kind)
            .field("capabilities", &self.capabilities)
            .finish()
    }
}

impl MockHarnessProvider {
    pub fn new(runtime_kind: RuntimeKind, capabilities: HarnessCapabilities) -> Self {
        Self {
            runtime_kind,
            capabilities,
            models: vec!["mock-model-v1".to_string()],
            script: Arc::new(StdMutex::new(VecDeque::new())),
            default_behavior: MockTurnBehavior::Complete {
                events: Vec::new(),
                final_text: "Mock turn completed.".to_string(),
                model: Some("mock-model-v1".to_string()),
                new_handle: Some(json!({ "provider": "mock", "handle_id": "hdl_default" })),
                delay: Duration::ZERO,
            },
            calls: Arc::new(StdMutex::new(Vec::new())),
            steers: Arc::new(StdMutex::new(Vec::new())),
            active_controls: Arc::new(StdMutex::new(HashMap::new())),
            compact_script: Arc::new(StdMutex::new(VecDeque::new())),
            compact_calls: Arc::new(StdMutex::new(Vec::new())),
            evicted_sessions: Arc::new(StdMutex::new(Vec::new())),
        }
    }

    pub fn push_behavior(&self, behavior: MockTurnBehavior) {
        self.script
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push_back(behavior);
    }

    pub fn push_compact_behavior(&self, behavior: MockCompactBehavior) {
        self.compact_script
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push_back(behavior);
    }

    pub fn calls(&self) -> Vec<RecordedMockTurnCall> {
        self.calls.lock().unwrap_or_else(|e| e.into_inner()).clone()
    }

    pub fn compact_calls(&self) -> Vec<RecordedMockCompactCall> {
        self.compact_calls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn evicted_sessions(&self) -> Vec<(OrgId, ChatSessionId)> {
        self.evicted_sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    pub fn recorded_steers(&self) -> Vec<(ChatSessionId, ChatTurnId, String)> {
        self.steers
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }
}

#[async_trait]
impl HarnessProvider for MockHarnessProvider {
    fn runtime_kind(&self) -> RuntimeKind {
        self.runtime_kind
    }

    fn descriptor(&self) -> HarnessProviderDescriptor {
        HarnessProviderDescriptor {
            runtime_kind: self.runtime_kind,
            provider_id: format!("mock-{}", crate::db::runtime_kind_to_str(self.runtime_kind)),
            display_name: format!("Mock {:?}", self.runtime_kind),
            configured: true,
            models: self.models.clone(),
            capabilities: self.capabilities,
        }
    }

    async fn run_turn(
        &self,
        req: ChatProviderTurnRequest,
        event_tx: mpsc::Sender<ChatTurnEvent>,
    ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
        let recorded = RecordedMockTurnCall {
            session_id: req.session_id.clone(),
            turn_id: req.turn_id.clone(),
            turn_seq: req.turn_seq,
            prompt: req.prompt.clone(),
            effective_autonomy: req.effective_autonomy,
            working_directory: req.working_directory.clone(),
            existing_handle: req.existing_handle.clone(),
            has_mcp_bridge: req.mcp_bridge.is_some(),
            mcp_extra_env: req
                .mcp_bridge
                .as_ref()
                .map(|b| b.extra_env.clone())
                .unwrap_or_default(),
        };
        self.calls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(recorded);

        let behavior = self
            .script
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop_front()
            .unwrap_or_else(|| self.default_behavior.clone());

        let (ctrl_tx, mut ctrl_rx) = mpsc::unbounded_channel();
        let key = (req.session_id.clone(), req.turn_id.clone());
        {
            let mut map = self
                .active_controls
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.insert(key.clone(), ctrl_tx);
        }
        let _active_guard = MapEntryGuard {
            map: Arc::clone(&self.active_controls),
            key,
        };

        match behavior {
            MockTurnBehavior::ExpireHandleOnce { reason } => {
                Err(ChatProviderError::HandleExpired { reason })
            }
            MockTurnBehavior::Fail { reason, retryable } => {
                let _ = event_tx
                    .send(ChatTurnEvent::TurnStarted {
                        runtime_kind: self.runtime_kind,
                        model: req.model.clone(),
                        resumed_session: req.existing_handle.is_some(),
                    })
                    .await;
                Err(ChatProviderError::Unavailable { reason, retryable })
            }
            MockTurnBehavior::Complete {
                events,
                final_text,
                model,
                new_handle,
                delay,
            } => {
                let _ = event_tx
                    .send(ChatTurnEvent::TurnStarted {
                        runtime_kind: self.runtime_kind,
                        model: model.clone().or(req.model.clone()),
                        resumed_session: req.existing_handle.is_some(),
                    })
                    .await;
                for ev in events {
                    let _ = event_tx.send(ev).await;
                }
                if !delay.is_zero() {
                    let sleep = tokio::time::sleep(delay);
                    tokio::pin!(sleep);
                    loop {
                        tokio::select! {
                            _ = &mut sleep => break,
                            Some(cmd) = ctrl_rx.recv() => {
                                if let MockControl::Interrupt(reason) = cmd {
                                    return Err(ChatProviderError::Interrupted {
                                        partial_text: Some(final_text),
                                        reason,
                                    });
                                }
                            }
                        }
                    }
                }
                let _ = event_tx
                    .send(ChatTurnEvent::DeltaText {
                        delta: final_text.clone(),
                    })
                    .await;
                Ok(ChatProviderTurnOutput {
                    new_handle,
                    final_text: Some(final_text),
                    model: model.or(req.model),
                    interrupted: false,
                })
            }
            MockTurnBehavior::WaitForControl {
                initial_events,
                partial_text,
                max_wait,
                new_handle,
            } => {
                let _ = event_tx
                    .send(ChatTurnEvent::TurnStarted {
                        runtime_kind: self.runtime_kind,
                        model: req.model.clone(),
                        resumed_session: req.existing_handle.is_some(),
                    })
                    .await;
                for ev in initial_events {
                    let _ = event_tx.send(ev).await;
                }
                let _ = event_tx
                    .send(ChatTurnEvent::DeltaText {
                        delta: partial_text.clone(),
                    })
                    .await;

                let mut assembled = partial_text;
                if max_wait.is_zero() {
                    Ok(ChatProviderTurnOutput {
                        new_handle,
                        final_text: Some(assembled),
                        model: Some("mock-model-v1".to_string()),
                        interrupted: false,
                    })
                } else {
                    match timeout(max_wait, ctrl_rx.recv()).await {
                        Ok(Some(MockControl::Steer(guidance))) => {
                            let addition = format!(" [steered: {guidance}]");
                            assembled.push_str(&addition);
                            let _ = event_tx
                                .send(ChatTurnEvent::DeltaText { delta: addition })
                                .await;
                            Ok(ChatProviderTurnOutput {
                                new_handle,
                                final_text: Some(assembled),
                                model: Some("mock-model-v1".to_string()),
                                interrupted: false,
                            })
                        }
                        Ok(Some(MockControl::Interrupt(reason))) => {
                            Err(ChatProviderError::Interrupted {
                                partial_text: Some(assembled),
                                reason,
                            })
                        }
                        Ok(None) | Err(_) => Ok(ChatProviderTurnOutput {
                            new_handle,
                            final_text: Some(assembled),
                            model: Some("mock-model-v1".to_string()),
                            interrupted: false,
                        }),
                    }
                }
            }
        }
    }

    async fn steer_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        guidance: &str,
    ) -> Result<(), ChatProviderError> {
        if !self.capabilities.supports_steer {
            return Err(ChatProviderError::UnsupportedCapability(
                "mock provider does not support mid-turn steer",
            ));
        }
        let tx = {
            let map = self
                .active_controls
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.get(&(session_id.clone(), turn_id.clone())).cloned()
        };
        let Some(tx) = tx else {
            return Err(ChatProviderError::TurnNotRunning);
        };
        self.steers.lock().unwrap_or_else(|e| e.into_inner()).push((
            session_id.clone(),
            turn_id.clone(),
            guidance.to_string(),
        ));
        tx.send(MockControl::Steer(guidance.to_string()))
            .map_err(|_| ChatProviderError::TurnNotRunning)
    }

    async fn interrupt_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<(), ChatProviderError> {
        if !self.capabilities.supports_interrupt {
            return Err(ChatProviderError::UnsupportedCapability(
                "mock provider does not support interrupt",
            ));
        }
        let tx = {
            let map = self
                .active_controls
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            map.get(&(session_id.clone(), turn_id.clone())).cloned()
        };
        let Some(tx) = tx else {
            return Err(ChatProviderError::TurnNotRunning);
        };
        tx.send(MockControl::Interrupt(reason.to_string()))
            .map_err(|_| ChatProviderError::TurnNotRunning)
    }

    async fn compact_session(
        &self,
        req: ChatSessionCompactRequest,
    ) -> Result<ChatSessionCompactOutput, ChatProviderError> {
        self.compact_calls
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(RecordedMockCompactCall {
                org_id: req.org_id,
                session_id: req.session_id,
                existing_handle: req.existing_handle.clone(),
                working_directory: req.working_directory,
            });
        if !self.capabilities.supports_native_compact {
            return Err(ChatProviderError::UnsupportedCapability("compact_session"));
        }
        let behavior = self
            .compact_script
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .pop_front();
        match behavior {
            Some(MockCompactBehavior::Succeed(out)) => Ok(out),
            Some(MockCompactBehavior::Unsupported) => {
                Err(ChatProviderError::UnsupportedCapability("compact_session"))
            }
            Some(MockCompactBehavior::HandleExpired { reason }) => {
                Err(ChatProviderError::HandleExpired { reason })
            }
            Some(MockCompactBehavior::Unavailable { reason, retryable }) => {
                Err(ChatProviderError::Unavailable { reason, retryable })
            }
            Some(MockCompactBehavior::Unconfigured) => Err(ChatProviderError::Unconfigured),
            None => Ok(ChatSessionCompactOutput {
                updated_handle: Some(req.existing_handle),
                used_tokens: None,
                max_tokens: None,
            }),
        }
    }

    async fn evict_session(&self, org_id: &OrgId, session_id: &ChatSessionId) {
        self.evicted_sessions
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push((org_id.clone(), session_id.clone()));
    }
}
