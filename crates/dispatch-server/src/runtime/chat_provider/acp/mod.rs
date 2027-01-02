//! Persistent streaming ACP v1 stdio chat harness provider, transport, MCP bridge, and steering.

mod antigravity;
mod handshake;
mod mcp;
mod provider;
mod steer;
mod transport;

pub use antigravity::AntigravityChatProvider;
pub use provider::{
    AcpChatProvider, DEFAULT_ACP_CHAT_HANDSHAKE_TIMEOUT, DEFAULT_ACP_STEER_CANCEL_TIMEOUT,
    DEFAULT_CURSOR_ACP_ARGS, DEFAULT_CURSOR_ACP_BINARY, MAX_ACP_CHAT_HANDSHAKE_TIMEOUT,
};
pub use transport::{AcpChatConnection, AcpChatTransport, StdAcpChatTransport};

#[cfg(test)]
pub(super) use handshake::{
    classify_acp_set_model_error, is_acp_model_rejection_error,
    is_acp_set_model_session_expired_error,
};
#[cfg(test)]
pub(super) use mcp::probe_mcp_dynamic_token_file_blocking;
#[cfg(test)]
pub(super) use steer::{AcpSteerCmd, is_acp_prompt_cancelled_error};
