//! Codex turn interruption and bounded stop verification.

use dispatch_core::RuntimeKind;
use serde_json::json;
use tokio::time::Instant;

use super::super::types::{RuntimeError, RuntimeSessionHandle, RuntimeStopVerification};
use super::super::{ensure_runtime_kind, validate_session_id};
use super::adapter::CodexAdapter;
use super::protocol::{latest_in_progress_turn_id, verify_thread_already_stopped};
use super::transport::RpcCallError;

impl CodexAdapter {
    pub(super) async fn cancel_session(
        &self,
        handle: &RuntimeSessionHandle,
        _reason: &str,
    ) -> Result<RuntimeStopVerification, RuntimeError> {
        ensure_runtime_kind(RuntimeKind::Codex, handle.runtime_kind)?;
        validate_session_id(RuntimeKind::Codex, &handle.session_id)?;
        let owned_extra = self.session_extra_secrets(&handle.session_id);
        let extra_refs: Vec<&str> = owned_extra.iter().map(|s| s.as_str()).collect();
        let secrets = self.collect_secrets(&extra_refs);

        // 1. Resolve `active_turn_id` from memory or hydrate from `thread/read` (e.g., after
        //    coordinator restart). If the thread is already terminal, report honestly.
        let cached_turn_id = self
            .cache
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .active_turns
            .get(&handle.session_id)
            .cloned();

        let turn_id = match cached_turn_id {
            Some(id) => id,
            None => {
                let thread = match self.read_thread_wire(&handle.session_id, &extra_refs).await {
                    Ok(t) => t,
                    Err(err) => {
                        return Ok(RuntimeStopVerification::Unknown {
                            reason: err.to_string(),
                        });
                    }
                };
                if let Some(terminal_ver) = verify_thread_already_stopped(&thread, &secrets) {
                    self.clear_thread_caches(handle);
                    return Ok(terminal_ver);
                }
                match latest_in_progress_turn_id(&thread.turns)
                    .or_else(|| thread.turns.last().map(|t| t.id.clone()))
                    .filter(|id| !id.trim().is_empty())
                {
                    Some(id) => id,
                    None => {
                        return Ok(RuntimeStopVerification::Unknown {
                            reason: "codex thread has no active turnId to interrupt".to_string(),
                        });
                    }
                }
            }
        };

        // 2. Send `turn/interrupt` for `(threadId, turnId)`. If the server rejects `turn/interrupt`
        //    (e.g., the turn finished naturally right before cancel arrived, or a newer turn started
        //    on the thread), inspect `thread/read` before failing closed so natural terminal
        //    outcomes are preserved and stale cached `turnId`s retry once with the live `turnId`.
        match self
            .rpc_call(
                "turn/interrupt",
                json!({
                    "threadId": handle.session_id,
                    "turnId": turn_id,
                }),
                false,
                &extra_refs,
            )
            .await
        {
            Ok(_) => {}
            Err(RpcCallError::ServerRejected(err)) => {
                if let Ok(thread) = self.read_thread_wire(&handle.session_id, &extra_refs).await {
                    if let Some(ver) = verify_thread_already_stopped(&thread, &secrets) {
                        self.clear_thread_caches(handle);
                        return Ok(ver);
                    }
                    if let Some(newer_turn_id) = latest_in_progress_turn_id(&thread.turns)
                        && newer_turn_id != turn_id
                    {
                        self.cache
                            .lock()
                            .unwrap_or_else(|e| e.into_inner())
                            .active_turns
                            .insert(handle.session_id.clone(), newer_turn_id.clone());
                        match self
                            .rpc_call(
                                "turn/interrupt",
                                json!({
                                    "threadId": handle.session_id,
                                    "turnId": newer_turn_id,
                                }),
                                false,
                                &extra_refs,
                            )
                            .await
                        {
                            Ok(_) => {}
                            Err(RpcCallError::ServerRejected(retry_err)) => {
                                if let Ok(rechecked) =
                                    self.read_thread_wire(&handle.session_id, &extra_refs).await
                                    && let Some(ver) =
                                        verify_thread_already_stopped(&rechecked, &secrets)
                                {
                                    self.clear_thread_caches(handle);
                                    return Ok(ver);
                                }
                                return Ok(RuntimeStopVerification::Unknown {
                                    reason: retry_err.to_string(),
                                });
                            }
                            Err(retry_err) => {
                                return Ok(RuntimeStopVerification::Unknown {
                                    reason: retry_err.into_runtime_error().to_string(),
                                });
                            }
                        }
                    } else {
                        return Ok(RuntimeStopVerification::Unknown {
                            reason: err.to_string(),
                        });
                    }
                } else {
                    return Ok(RuntimeStopVerification::Unknown {
                        reason: err.to_string(),
                    });
                }
            }
            Err(err) => {
                return Ok(RuntimeStopVerification::Unknown {
                    reason: err.into_runtime_error().to_string(),
                });
            }
        }

        // 3. Verify async interrupt completion via bounded `thread/read` (`includeTurns: true`)
        //    polling. Only confirm stop when the thread is no longer active and the latest turn
        //    is terminal.
        let deadline = Instant::now() + self.config.cancel_grace_period;
        loop {
            let verified_thread = match self.read_thread_wire(&handle.session_id, &extra_refs).await
            {
                Ok(t) => t,
                Err(err) => {
                    return Ok(RuntimeStopVerification::Unknown {
                        reason: format!("failed verifying codex interrupt via thread/read: {err}"),
                    });
                }
            };

            if let Some(ver) = verify_thread_already_stopped(&verified_thread, &secrets) {
                self.clear_thread_caches(handle);
                return Ok(ver);
            }

            if let Some(in_prog) = latest_in_progress_turn_id(&verified_thread.turns) {
                self.cache
                    .lock()
                    .unwrap_or_else(|e| e.into_inner())
                    .active_turns
                    .insert(handle.session_id.clone(), in_prog);
            }

            let now = Instant::now();
            if now >= deadline {
                return Ok(RuntimeStopVerification::Unknown {
                    reason: "codex turn still active after turn/interrupt grace period".to_string(),
                });
            }
            let remaining = deadline.saturating_duration_since(now);
            tokio::time::sleep(remaining.min(self.config.cancel_poll_interval)).await;
        }
    }
}
