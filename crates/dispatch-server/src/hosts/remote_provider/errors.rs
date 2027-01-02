//! Maps remote host registry and tunnel RPC errors to [`ChatProviderError`].

use crate::hosts::protocol::HostRpcErrorCode;
use crate::hosts::registry::HostRegistryError;
use crate::runtime::ChatProviderError;

pub(super) fn map_registry_err_to_chat_err(
    host_name: &str,
    err: HostRegistryError,
) -> ChatProviderError {
    match err {
        HostRegistryError::HostOffline => ChatProviderError::Unavailable {
            reason: format!(
                "Assigned host `{host_name}` is offline or disconnected mid-turn. Check Settings → Hosts."
            ),
            retryable: true,
        },
        HostRegistryError::Timeout => ChatProviderError::Unavailable {
            reason: format!("Timed out waiting for remote host `{host_name}`."),
            retryable: true,
        },
        HostRegistryError::Transport(reason) => ChatProviderError::Unavailable {
            reason,
            retryable: true,
        },
        HostRegistryError::Remote {
            code,
            message,
            partial_text,
            retryable,
        } => match code {
            HostRpcErrorCode::Unconfigured | HostRpcErrorCode::BinaryMissing => {
                ChatProviderError::Unavailable {
                    reason: message,
                    retryable: false,
                }
            }
            HostRpcErrorCode::UnsupportedCapability => ChatProviderError::UnsupportedCapability(
                "operation not supported by remote harness",
            ),
            HostRpcErrorCode::HandleExpired => ChatProviderError::HandleExpired { reason: message },
            HostRpcErrorCode::TurnNotRunning => ChatProviderError::TurnNotRunning,
            HostRpcErrorCode::Interrupted => ChatProviderError::Interrupted {
                partial_text,
                reason: message,
            },
            _ => ChatProviderError::Unavailable {
                reason: message,
                retryable,
            },
        },
    }
}
