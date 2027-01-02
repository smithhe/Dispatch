//! Provider failures and their translation to host RPC results.

use dispatch_server::hosts::{HostRpcErrorCode, HostRpcResult};
use dispatch_server::runtime::ChatProviderError;

pub(super) const DISCONNECTED: &str = "Tunnel connection to dispatch-server was lost";

pub(super) fn disconnected_result() -> HostRpcResult {
    ResolveProviderError::retryable(HostRpcErrorCode::Unavailable, DISCONNECTED).into_rpc_result()
}

#[derive(Debug)]
pub(super) struct ResolveProviderError {
    pub(super) code: HostRpcErrorCode,
    pub(super) message: String,
    pub(super) retryable: bool,
}

impl ResolveProviderError {
    pub(super) fn stale() -> Self {
        Self::retryable(
            HostRpcErrorCode::Unavailable,
            "agent runtime configuration or authentication changed; retry turn",
        )
    }

    pub(super) fn new(code: HostRpcErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            retryable: false,
        }
    }

    pub(super) fn retryable(code: HostRpcErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
            retryable: true,
        }
    }

    pub(super) fn into_rpc_result(self) -> HostRpcResult {
        HostRpcResult::Err {
            code: self.code,
            message: self.message,
            partial_text: None,
            retryable: self.retryable,
        }
    }
}

pub(super) fn map_chat_err_to_rpc(err: ChatProviderError) -> HostRpcResult {
    match err {
        ChatProviderError::Unconfigured => HostRpcResult::Err {
            code: HostRpcErrorCode::Unconfigured,
            message: "chat harness provider is not configured".to_string(),
            partial_text: None,
            retryable: false,
        },
        ChatProviderError::UnsupportedCapability(msg) => HostRpcResult::Err {
            code: HostRpcErrorCode::UnsupportedCapability,
            message: msg.to_string(),
            partial_text: None,
            retryable: false,
        },
        ChatProviderError::HandleExpired { reason } => HostRpcResult::Err {
            code: HostRpcErrorCode::HandleExpired,
            message: reason,
            partial_text: None,
            retryable: true,
        },
        ChatProviderError::TurnNotRunning => HostRpcResult::Err {
            code: HostRpcErrorCode::TurnNotRunning,
            message: "turn is not currently running".to_string(),
            partial_text: None,
            retryable: false,
        },
        ChatProviderError::Interrupted {
            partial_text,
            reason,
        } => HostRpcResult::Err {
            code: HostRpcErrorCode::Interrupted,
            message: reason,
            partial_text,
            retryable: false,
        },
        ChatProviderError::Unavailable { reason, retryable } => HostRpcResult::Err {
            code: HostRpcErrorCode::Unavailable,
            message: reason,
            partial_text: None,
            retryable,
        },
    }
}
