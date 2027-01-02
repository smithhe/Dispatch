//! Codex App-Server v2 WebSocket chat provider, protocol helpers, and compaction tracker.

mod compact;
mod protocol;
mod provider;

pub use provider::CodexChatProvider;

#[cfg(test)]
pub(super) use compact::{
    CodexCompactTracker, CompactEvent, MAX_PRE_ACK_COMPACT_EVENTS, MAX_TRACKED_COMPACT_TURNS,
};
#[cfg(test)]
pub(super) use protocol::{CodexControlCmd, build_codex_mcp_config, is_codex_handle_expired_error};
