//! Codex `app-server` v2 WebSocket runtime adapter.
//!
//! Speaks the real `codex app-server` v2 JSON-RPC protocol over `tokio-tungstenite` (pure-Rust
//! `rustls`), enforcing `wss://` for all non-loopback hosts while allowing `ws://127.0.0.1` /
//! `localhost` / `[::1]` for local mock tests:
//! - Performs `initialize` request + `initialized` notification handshake on every WebSocket
//!   connection before dispatching RPCs.
//! - Launches isolated runs via `thread/start` (configuring Dispatch as a stdio `dispatch-mcp`
//!   server when `mcp_bridge` is supplied) followed by `turn/start`.
//! - Polls status via `thread/read` (`includeTurns: true`), emitting `Heartbeat` whenever turn
//!   items or server notifications advance while returning plain `Running` on idle polls so real
//!   stalls still trip the stall timeout.
//! - Reattaches via `thread/resume` (falling back to `thread/read` with `includeTurns: true` when
//!   turns are omitted) and verifies cancellation via `turn/interrupt` + bounded `thread/read`
//!   polling (checking already-terminal state on reject and failing closed to `Unknown`).

mod adapter;
mod cache;
mod cancel;
mod config;
mod launch;
mod launch_guard;
mod lifecycle;
mod protocol;
mod secrets;
mod transport;

pub use self::adapter::CodexAdapter;
pub use self::config::CodexAdapterConfig;

#[cfg(test)]
mod tests;
