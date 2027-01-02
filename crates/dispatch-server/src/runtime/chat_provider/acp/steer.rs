//! Mid-turn ACP steering command queue and cancellation error classification.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex as StdMutex};

use serde_json::Value;
use tokio::sync::{mpsc, oneshot};

use super::super::contract::ActiveTurnKey;
use super::super::types::ChatProviderError;

pub(in crate::runtime::chat_provider) type ActiveAcpSteers =
    Arc<StdMutex<HashMap<ActiveTurnKey, mpsc::UnboundedSender<AcpSteerCmd>>>>;

pub(in crate::runtime::chat_provider) struct AcpSteerCmd {
    pub(in crate::runtime::chat_provider) guidance: String,
    pub(in crate::runtime::chat_provider) ack: oneshot::Sender<Result<(), ChatProviderError>>,
}

impl AcpSteerCmd {
    /// Returns `true` when the caller has already dropped its ack receiver (e.g. caller timed out
    /// or disconnected) so stale steer commands are discarded instead of cancelling or reprompting
    /// an active turn.
    pub(super) fn is_stale(&self) -> bool {
        self.ack.is_closed()
    }
}

pub(super) struct AcpSteerState {
    pub(super) pending: VecDeque<AcpSteerCmd>,
    pub(super) rx: mpsc::UnboundedReceiver<AcpSteerCmd>,
}

impl AcpSteerState {
    pub(super) fn new(rx: mpsc::UnboundedReceiver<AcpSteerCmd>) -> Self {
        Self {
            pending: VecDeque::new(),
            rx,
        }
    }

    pub(super) fn drain_ready_into_pending(&mut self) {
        while let Ok(cmd) = self.rx.try_recv() {
            if !cmd.is_stale() {
                self.pending.push_back(cmd);
            }
        }
    }

    pub(super) fn discard_stale_pending(&mut self) {
        self.pending.retain(|cmd| !cmd.is_stale());
    }

    pub(super) fn reject_ready_with(&mut self, make_err: impl Fn() -> ChatProviderError) {
        while let Ok(cmd) = self.rx.try_recv() {
            if !cmd.is_stale() {
                let _ = cmd.ack.send(Err(make_err()));
            }
        }
    }

    pub(super) fn fail_all(&mut self, make_err: impl Fn() -> ChatProviderError) {
        while let Some(cmd) = self.pending.pop_front() {
            if !cmd.is_stale() {
                let _ = cmd.ack.send(Err(make_err()));
            }
        }
        self.reject_ready_with(make_err);
    }

    pub(super) fn close_with_err(&mut self, make_err: impl Fn() -> ChatProviderError) {
        self.rx.close();
        self.fail_all(make_err);
    }
}

impl Drop for AcpSteerState {
    fn drop(&mut self) {
        self.rx.close();
        self.fail_all(|| ChatProviderError::TurnNotRunning);
    }
}

/// Allowlist of ACP JSON-RPC error payloads that represent a cancelled `session/prompt` request
/// rather than a fatal auth, session, model, parameter, or rate-limit failure.
pub(in crate::runtime::chat_provider) fn is_acp_prompt_cancelled_error(err_val: &Value) -> bool {
    let code = err_val.get("code").and_then(Value::as_i64);
    if code == Some(-32800) {
        return true;
    }
    // Never treat standard JSON-RPC protocol or parameter errors as cancellation.
    if matches!(code, Some(-32700 | -32600 | -32601 | -32602)) {
        return false;
    }
    let Some(raw_msg) = err_val.get("message").and_then(Value::as_str) else {
        return false;
    };
    let normalized = raw_msg
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .trim_end_matches(['.', '!', ':'])
        .to_ascii_lowercase();
    matches!(
        normalized.as_str(),
        "cancelled"
            | "canceled"
            | "request cancelled"
            | "request canceled"
            | "turn cancelled"
            | "turn canceled"
            | "prompt cancelled"
            | "prompt canceled"
            | "operation cancelled"
            | "operation canceled"
    )
}
