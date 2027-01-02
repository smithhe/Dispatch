//! [`HarnessProvider`] implementation for [`RemoteHostHarnessProvider`] control and compaction RPCs.

use async_trait::async_trait;
use dispatch_core::{ChatSessionId, ChatTurnId, OrgId, RuntimeKind};
use tokio::sync::mpsc;

use crate::hosts::protocol::{HostRpcErrorCode, HostRpcRequest, HostRpcResponse};
use crate::hosts::registry::HostRegistryError;
use crate::owner::providers::{capabilities_for_mode, display_name_for};
use crate::runtime::{
    ChatProviderError, ChatProviderTurnOutput, ChatProviderTurnRequest, ChatSessionCompactOutput,
    ChatSessionCompactRequest, ChatTurnEvent, HarnessCapabilities, HarnessProvider,
    HarnessProviderDescriptor,
};

use super::errors::map_registry_err_to_chat_err;
use super::provider::{CONTROL_RPC_TIMEOUT, RemoteHostHarnessProvider};

#[async_trait]
impl HarnessProvider for RemoteHostHarnessProvider {
    fn runtime_kind(&self) -> RuntimeKind {
        self.config.runtime_kind
    }

    fn descriptor(&self) -> HarnessProviderDescriptor {
        let mode_caps = capabilities_for_mode(self.config.runtime_kind, &self.config.mode);
        HarnessProviderDescriptor {
            runtime_kind: self.config.runtime_kind,
            provider_id: format!(
                "remote:{}:{}",
                self.config.host_id.as_str(),
                self.config.mode
            ),
            display_name: format!(
                "{} ({})",
                display_name_for(self.config.runtime_kind),
                self.config.host_name
            ),
            configured: true,
            models: Vec::new(),
            capabilities: HarnessCapabilities {
                supports_streaming: mode_caps.supports_streaming,
                supports_session_resume: mode_caps.supports_session_resume,
                supports_mcp: mode_caps.supports_mcp,
                supports_steer: mode_caps.supports_steer,
                supports_interrupt: mode_caps.supports_interrupt,
                supports_worktree_edits: mode_caps.supports_worktree_edits,
                supports_native_compact: mode_caps.supports_native_compact,
            },
        }
    }

    async fn run_turn(
        &self,
        req: ChatProviderTurnRequest,
        event_tx: mpsc::Sender<ChatTurnEvent>,
    ) -> Result<ChatProviderTurnOutput, ChatProviderError> {
        self.run_turn_inner(req, event_tx).await
    }

    async fn steer_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        guidance: &str,
    ) -> Result<(), ChatProviderError> {
        let res = self
            .registry
            .call_rpc(
                &self.config.host_id,
                HostRpcRequest::TurnSteer {
                    session_id: session_id.clone(),
                    turn_id: turn_id.clone(),
                    guidance: guidance.to_string(),
                },
                CONTROL_RPC_TIMEOUT,
            )
            .await;
        match res {
            Ok(_) => Ok(()),
            Err(err) => Err(map_registry_err_to_chat_err(&self.config.host_name, err)),
        }
    }

    async fn interrupt_turn(
        &self,
        session_id: &ChatSessionId,
        turn_id: &ChatTurnId,
        reason: &str,
    ) -> Result<(), ChatProviderError> {
        let res = self
            .registry
            .call_rpc(
                &self.config.host_id,
                HostRpcRequest::TurnInterrupt {
                    session_id: session_id.clone(),
                    turn_id: turn_id.clone(),
                    reason: reason.to_string(),
                },
                CONTROL_RPC_TIMEOUT,
            )
            .await;
        match res {
            Ok(_) => Ok(()),
            Err(err) => Err(map_registry_err_to_chat_err(&self.config.host_name, err)),
        }
    }

    async fn compact_session(
        &self,
        req: ChatSessionCompactRequest,
    ) -> Result<ChatSessionCompactOutput, ChatProviderError> {
        if !self.capabilities().supports_native_compact {
            return Err(ChatProviderError::UnsupportedCapability("compact_session"));
        }
        let connection_id = match self
            .registry
            .native_compact_connection(&self.config.host_id)
        {
            Some((id, Some(true))) => id,
            Some((_, Some(false))) => {
                return Err(ChatProviderError::UnsupportedCapability(
                    "session_native_compact_rpc",
                ));
            }
            Some((_, None)) => {
                return Err(ChatProviderError::Unavailable {
                    reason: format!(
                        "Assigned host `{}` is still completing its tunnel handshake; retry context compaction momentarily.",
                        self.config.host_name
                    ),
                    retryable: true,
                });
            }
            None => {
                return Err(ChatProviderError::Unavailable {
                    reason: format!(
                        "Assigned host `{}` is currently offline. Check Settings → Hosts to reconnect it.",
                        self.config.host_name
                    ),
                    retryable: true,
                });
            }
        };
        let rpc_timeout = req
            .timeout
            .saturating_add(self.rpc_timeout_grace)
            .max(CONTROL_RPC_TIMEOUT);
        let res = self
            .registry
            .call_rpc_on_connection(
                &self.config.host_id,
                connection_id,
                HostRpcRequest::SessionNativeCompact {
                    org_id: req.org_id,
                    session_id: req.session_id,
                    agent_id: self.config.agent_id.clone(),
                    runtime_kind: self.config.runtime_kind,
                    mode: self.config.mode.clone(),
                    binary_path: self.config.binary_path.clone(),
                    ws_url: self.config.ws_url.clone(),
                    api_base_url: self.config.api_base_url.clone(),
                    api_secret: self.config.api_secret.clone(),
                    existing_handle: req.existing_handle,
                    timeout_ms: req.timeout.as_millis().min(u64::MAX as u128) as u64,
                },
                rpc_timeout,
            )
            .await;
        match res {
            Ok(HostRpcResponse::SessionNativeCompacted {
                updated_handle,
                used_tokens,
                max_tokens,
            }) => Ok(ChatSessionCompactOutput {
                updated_handle,
                used_tokens,
                max_tokens,
            }),
            Ok(_) => Err(ChatProviderError::Unavailable {
                reason: "Remote host returned an unexpected response for native session compaction"
                    .to_string(),
                retryable: true,
            }),
            Err(HostRegistryError::Remote {
                code: HostRpcErrorCode::UnsupportedCapability,
                ..
            }) => Err(ChatProviderError::UnsupportedCapability("compact_session")),
            Err(HostRegistryError::Remote {
                code: HostRpcErrorCode::BadRequest,
                message,
                ..
            }) if {
                let lower = message.to_ascii_lowercase();
                lower.contains("unknown variant")
                    && (lower.contains("session_native_compact")
                        || lower.contains("sessionnativecompact"))
            } =>
            {
                Err(ChatProviderError::UnsupportedCapability("compact_session"))
            }
            Err(err) => Err(map_registry_err_to_chat_err(&self.config.host_name, err)),
        }
    }

    async fn evict_session(&self, org_id: &OrgId, session_id: &ChatSessionId) {
        let _ = self
            .registry
            .call_rpc(
                &self.config.host_id,
                HostRpcRequest::SessionCompact {
                    org_id: org_id.clone(),
                    session_id: session_id.clone(),
                },
                CONTROL_RPC_TIMEOUT,
            )
            .await;
    }
}
