//! Deduplicated Codex thread and turn launch orchestration.

use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use chrono::Utc;
use dispatch_core::RuntimeKind;
use serde_json::{Map, Value, json};
use tokio::sync::watch;
use zeroize::Zeroizing;

use super::super::types::{
    RuntimeError, RuntimeLaunchReceipt, RuntimeLaunchRequest, RuntimeSessionHandle,
    RuntimeSessionStatus,
};
use super::super::{ensure_runtime_kind, redact_secrets, validate_session_id};
use super::adapter::CodexAdapter;
use super::cache::{InFlightCodexLaunch, InFlightCodexOutcome};
use super::launch_guard::CodexLaunchGuard;
use super::protocol::{CodexThreadEnvelope, CodexTurnEnvelope, map_codex_turn_status};
use super::transport::RpcCallError;

impl CodexAdapter {
    pub(super) async fn launch_session(
        &self,
        req: RuntimeLaunchRequest,
    ) -> Result<RuntimeLaunchReceipt, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Codex, req.runtime_kind)?;
        req.validate()?;

        // Atomic check-and-reserve under `self.cache`: concurrent identical launches wait on the
        // in-flight leader and receive a deduplicated receipt instead of starting duplicate threads.
        let mut launch_guard = loop {
            let waiter_rx = {
                let mut cache = self.cache.lock().unwrap_or_else(|e| e.into_inner());
                if let Some(existing) = cache.idempotency.get(&req.idempotency_key).cloned() {
                    if existing.execution_id != req.execution_id
                        || existing.ticket_id != req.ticket_id
                        || existing.agent_id != req.agent_id
                    {
                        return Err(RuntimeError::InvalidRequest {
                            reason:
                                "idempotency_key already bound to a different execution/ticket/agent"
                                    .to_string(),
                        });
                    }
                    return Ok(RuntimeLaunchReceipt {
                        handle: existing,
                        deduplicated: true,
                        launched_at: Utc::now(),
                        initial_status: RuntimeSessionStatus::Running,
                    });
                }
                if let Some(ambiguous) = cache.ambiguous_launches.get(&req.idempotency_key) {
                    if ambiguous.execution_id != req.execution_id
                        || ambiguous.ticket_id != req.ticket_id
                        || ambiguous.agent_id != req.agent_id
                    {
                        return Err(RuntimeError::InvalidRequest {
                            reason:
                                "idempotency_key already bound to a different execution/ticket/agent"
                                    .to_string(),
                        });
                    }
                    return Err(RuntimeError::AmbiguousLaunch {
                        runtime: RuntimeKind::Codex,
                        message: ambiguous.message.clone(),
                    });
                }
                if let Some(in_flight) = cache.in_flight_launches.get(&req.idempotency_key) {
                    if in_flight.execution_id != req.execution_id
                        || in_flight.ticket_id != req.ticket_id
                        || in_flight.agent_id != req.agent_id
                    {
                        return Err(RuntimeError::InvalidRequest {
                            reason:
                                "idempotency_key already bound to a different execution/ticket/agent"
                                    .to_string(),
                        });
                    }
                    Some(in_flight.tx.subscribe())
                } else {
                    let token = cache.next_launch_token;
                    cache.next_launch_token = cache.next_launch_token.wrapping_add(1);
                    let (tx, _initial_rx) = watch::channel(None);
                    let tx = Arc::new(tx);
                    let remote_send_attempted = Arc::new(AtomicBool::new(false));
                    cache.in_flight_launches.insert(
                        req.idempotency_key.clone(),
                        InFlightCodexLaunch {
                            token,
                            execution_id: req.execution_id.clone(),
                            ticket_id: req.ticket_id.clone(),
                            agent_id: req.agent_id.clone(),
                            tx: Arc::clone(&tx),
                        },
                    );
                    break CodexLaunchGuard {
                        cache: Arc::clone(&self.cache),
                        execution_id: req.execution_id.clone(),
                        ticket_id: req.ticket_id.clone(),
                        agent_id: req.agent_id.clone(),
                        idempotency_key: req.idempotency_key.clone(),
                        token,
                        outcome_tx: Some(tx),
                        remote_send_attempted,
                        armed: true,
                    };
                }
            };

            let mut rx = waiter_rx.expect("waiter_rx present when loop did not break");
            let outcome = match rx.wait_for(|val| val.is_some()).await {
                Ok(val) => val.clone().expect("wait_for guarantees Some"),
                Err(_) => InFlightCodexOutcome::Cancelled,
            };
            match outcome {
                InFlightCodexOutcome::Succeeded {
                    handle,
                    initial_status,
                } => {
                    return Ok(RuntimeLaunchReceipt {
                        handle,
                        deduplicated: true,
                        launched_at: Utc::now(),
                        initial_status,
                    });
                }
                InFlightCodexOutcome::Failed(err_snapshot) => {
                    return Err(err_snapshot.into_error());
                }
                InFlightCodexOutcome::Cancelled => continue,
            }
        };

        let extra_secrets = req.secret_slices();

        // 1. Build valid `ThreadStartParams` without unknown top-level keys.
        let mut start_params = Map::new();
        start_params.insert("ephemeral".to_string(), Value::Bool(false));
        if let Some(ref cwd) = req.working_directory {
            start_params.insert("cwd".to_string(), Value::String(cwd.clone()));
        }
        if let Some(model) = req.metadata.get("model").filter(|v| !v.trim().is_empty()) {
            start_params.insert("model".to_string(), Value::String(model.clone()));
        }
        if let Some(policy) = req
            .metadata
            .get("approvalPolicy")
            .or_else(|| req.metadata.get("approval_policy"))
            .filter(|v| !v.trim().is_empty())
        {
            start_params.insert("approvalPolicy".to_string(), Value::String(policy.clone()));
        }
        if let Some(sandbox) = req.metadata.get("sandbox").filter(|v| !v.trim().is_empty()) {
            start_params.insert("sandbox".to_string(), Value::String(sandbox.clone()));
        }
        if let Some(ref bridge) = req.mcp_bridge {
            // Configure Dispatch as a stdio `dispatch-mcp` MCP server (since `dispatch-server`
            // exposes REST routes and MCP is served over stdio by `dispatch-mcp`), always using
            // the trusted adapter-configured `mcp_bin` path and stripping reserved keys.
            let mcp_bin = self.config.mcp_bin.trim();
            let mut env_map = Map::new();
            for (k, v) in &bridge.extra_env {
                if !k.eq_ignore_ascii_case("DISPATCH_MCP_BIN")
                    && !k.eq_ignore_ascii_case("DISPATCH_MCP_URL")
                    && !k.eq_ignore_ascii_case("DISPATCH_SERVER_URL")
                    && !k.eq_ignore_ascii_case("DISPATCH_WORKER_TOKEN")
                    && !k.eq_ignore_ascii_case("DISPATCH_WORKER_TOKEN_FILE")
                {
                    env_map.insert(k.clone(), Value::String(v.clone()));
                }
            }
            env_map.insert(
                "DISPATCH_SERVER_URL".to_string(),
                Value::String(bridge.endpoint_url.clone()),
            );
            env_map.insert(
                "DISPATCH_WORKER_TOKEN".to_string(),
                Value::String(bridge.worker_token.expose().to_string()),
            );
            start_params.insert(
                "config".to_string(),
                json!({
                    "mcp_servers": {
                        "dispatch": {
                            "command": mcp_bin,
                            "args": [],
                            "env": Value::Object(env_map),
                        }
                    }
                }),
            );
        }

        let remote_send_attempted = Arc::clone(&launch_guard.remote_send_attempted);
        let thread_result = match self
            .rpc_call_with_send_flag(
                "thread/start",
                Value::Object(start_params),
                false,
                &extra_secrets,
                Some(&remote_send_attempted),
            )
            .await
        {
            Ok(val) => val,
            Err(RpcCallError::PostSendAmbiguous(err)) => {
                let err = RuntimeError::AmbiguousLaunch {
                    runtime: RuntimeKind::Codex,
                    message: err.to_string(),
                };
                launch_guard.finish_error(&err);
                return Err(err);
            }
            Err(err) => {
                let err = err.into_runtime_error();
                launch_guard.finish_error(&err);
                return Err(err);
            }
        };

        let secrets = self.collect_secrets(&extra_secrets);
        let parsed_thread: CodexThreadEnvelope = match serde_json::from_value(thread_result) {
            Ok(v) => v,
            Err(err) => {
                let err = RuntimeError::AmbiguousLaunch {
                    runtime: RuntimeKind::Codex,
                    message: redact_secrets(
                        &format!("invalid thread/start response after acceptance: {err}"),
                        &secrets,
                    ),
                };
                launch_guard.finish_error(&err);
                return Err(err);
            }
        };

        let thread_id = parsed_thread.thread.id.trim().to_string();
        if thread_id.is_empty() {
            let err = RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Codex,
                message: "thread/start response missing thread.id after acceptance".to_string(),
            };
            launch_guard.finish_error(&err);
            return Err(err);
        }
        if let Err(err) = validate_session_id(RuntimeKind::Codex, &thread_id) {
            let err = RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Codex,
                message: format!("thread/start returned invalid thread.id: {err}"),
            };
            launch_guard.finish_error(&err);
            return Err(err);
        }

        // 2. Start the execution turn on the newly created thread (`TurnStartParams`).
        let turn_params = json!({
            "threadId": thread_id,
            "input": [
                {
                    "type": "text",
                    "text": req.prompt,
                }
            ]
        });
        let turn_result = match self
            .rpc_call_with_send_flag(
                "turn/start",
                turn_params,
                false,
                &extra_secrets,
                Some(&remote_send_attempted),
            )
            .await
        {
            Ok(val) => val,
            Err(RpcCallError::PostSendAmbiguous(err)) => {
                let err = RuntimeError::AmbiguousLaunch {
                    runtime: RuntimeKind::Codex,
                    message: format!(
                        "turn/start ambiguous after thread/start ({thread_id}): {err}"
                    ),
                };
                launch_guard.finish_error(&err);
                return Err(err);
            }
            Err(err) => {
                let err = err.into_runtime_error();
                launch_guard.finish_error(&err);
                return Err(err);
            }
        };

        let parsed_turn: CodexTurnEnvelope = match serde_json::from_value(turn_result) {
            Ok(v) => v,
            Err(err) => {
                let err = RuntimeError::AmbiguousLaunch {
                    runtime: RuntimeKind::Codex,
                    message: redact_secrets(
                        &format!("invalid turn/start response after acceptance: {err}"),
                        &secrets,
                    ),
                };
                launch_guard.finish_error(&err);
                return Err(err);
            }
        };
        let turn_id = parsed_turn.turn.id.trim().to_string();
        if turn_id.is_empty() {
            let err = RuntimeError::AmbiguousLaunch {
                runtime: RuntimeKind::Codex,
                message: "turn/start response missing turn.id after acceptance".to_string(),
            };
            launch_guard.finish_error(&err);
            return Err(err);
        }

        let owned_session_secrets: Vec<Zeroizing<String>> = extra_secrets
            .iter()
            .filter(|s| !s.is_empty())
            .map(|s| Zeroizing::new((*s).to_string()))
            .collect();
        let initial_status = map_codex_turn_status(&parsed_turn.turn, &secrets);

        let handle = RuntimeSessionHandle {
            session_id: thread_id.clone(),
            execution_id: req.execution_id.clone(),
            ticket_id: req.ticket_id,
            agent_id: req.agent_id,
            host_id: req.host_id,
            runtime_kind: RuntimeKind::Codex,
            idempotency_key: req.idempotency_key,
            profile: req.profile,
        };

        launch_guard.finish_success(
            req.execution_id,
            thread_id,
            turn_id,
            parsed_turn.turn.items.len(),
            owned_session_secrets,
            handle.clone(),
            initial_status.clone(),
        );

        Ok(RuntimeLaunchReceipt {
            handle,
            deduplicated: false,
            launched_at: Utc::now(),
            initial_status,
        })
    }
}
