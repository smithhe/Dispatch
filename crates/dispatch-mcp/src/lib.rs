//! Static Rust stdio MCP bridge binary (`rmcp`) for Dispatch agent execution runtimes.
//!
//! Compiles as a standalone binary with zero Node.js dependency and pure-Rust TLS (`rustls`),
//! reserving `stdout` strictly for MCP JSON-RPC framing.

#![deny(clippy::print_stdout)]

pub mod client;
pub mod config;
pub mod server;
pub mod tools;

pub use client::{DispatchWorkerClient, WorkerClientError};
pub use config::{McpConfig, McpConfigError, validate_and_normalize_server_url};
pub use server::{DispatchMcpServer, serve_async_rw, serve_stdio};
