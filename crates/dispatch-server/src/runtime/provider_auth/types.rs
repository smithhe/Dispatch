//! Provider authentication session types, CLI contracts, limits, and callbacks.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use dispatch_core::{OrgId, RuntimeKind};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::{mpsc, oneshot};
use utoipa::ToSchema;

use crate::auth::SecretToken;

/// Default bounded TTL for an active browser-OAuth CLI login session (5 minutes).
pub const DEFAULT_AUTH_SESSION_TTL: Duration = Duration::from_secs(300);
/// Default timeout for non-interactive status / logout CLI probes.
pub const DEFAULT_CLI_PROBE_TIMEOUT: Duration = Duration::from_secs(15);
/// Maximum accepted length of a user-pasted OAuth authorization code.
pub const MAX_AUTH_CODE_BYTES: usize = 2048;

/// Lifecycle state of an active or recently finished browser-OAuth CLI login session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ProviderAuthSessionState {
    Starting,
    AwaitingBrowser,
    AwaitingCode,
    Completed,
    Failed,
    Cancelled,
}

impl ProviderAuthSessionState {
    pub const fn is_active(self) -> bool {
        matches!(
            self,
            Self::Starting | Self::AwaitingBrowser | Self::AwaitingCode
        )
    }
}

/// Public secret-free snapshot of a provider browser-OAuth login session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct ProviderAuthSessionSnapshot {
    pub session_id: String,
    pub runtime_kind: RuntimeKind,
    pub status: ProviderAuthSessionState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub auth_url: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device_code: Option<String>,
    pub needs_code_input: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub started_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

/// Non-interactive CLI command specification (for status probes and official logout).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CliCommandSpec {
    pub runtime_kind: RuntimeKind,
    pub binary: String,
    pub args: Vec<String>,
    pub isolated_home_dir: Option<PathBuf>,
    pub extra_env: BTreeMap<String, String>,
    pub timeout: Duration,
}

/// Interactive browser-OAuth CLI login specification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CliLoginSpec {
    pub runtime_kind: RuntimeKind,
    pub binary: String,
    pub args: Vec<String>,
    pub isolated_home_dir: Option<PathBuf>,
    pub extra_env: BTreeMap<String, String>,
    pub needs_code_input: bool,
}

/// Bounded captured output from a non-interactive CLI probe or logout invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CliCommandOutput {
    pub exit_code: Option<i32>,
    pub stdout: String,
    pub stderr: String,
}

impl CliCommandOutput {
    pub fn success(&self) -> bool {
        self.exit_code == Some(0)
    }
}

/// Errors produced by [`crate::runtime::ProviderCliTransport`] or
/// [`crate::runtime::ProviderAuthManager`].
#[derive(Debug, Error)]
pub enum ProviderAuthError {
    #[error("CLI binary `{0}` was not found")]
    BinaryNotFound(String),
    #[error("an authentication session is already in progress for this provider")]
    SessionAlreadyActive,
    #[error("no active authentication session exists for this provider")]
    NoActiveSession,
    #[error("this provider sign-in flow does not accept pasted authorization codes")]
    CodeInputNotSupported,
    #[error("invalid authorization code: {0}")]
    InvalidCode(&'static str),
    #[error("CLI command failed: {0}")]
    CommandFailed(String),
}

/// Live handle to an interactive browser-OAuth CLI subprocess.
pub trait ProviderAuthProcess: Send {
    /// Writes a single line (e.g., user-pasted OAuth authorization code) to child stdin without
    /// logging the secret.
    fn write_stdin_secret(&mut self, secret: &SecretToken) -> Result<(), ProviderAuthError>;

    /// Takes the bounded line stream emitting combined stdout/stderr lines from the login CLI.
    fn take_output_rx(&mut self) -> Option<mpsc::Receiver<String>>;

    /// Takes the oneshot completion receiver resolving to `Ok(exit_code)` when the child exits.
    fn take_exit_rx(&mut self) -> Option<oneshot::Receiver<Option<i32>>>;

    /// Returns a thread-safe handle that can terminate the child's process group cleanly.
    fn killer(&self) -> Arc<dyn ProviderAuthKiller>;
}

/// Thread-safe handle to terminate a spawned auth login process group cleanly.
pub trait ProviderAuthKiller: Send + Sync {
    fn terminate(&self);
}

/// Pluggable CLI transport trait enabling deterministic mock tests for binary checks, status
/// probes, logout, and streaming OAuth login sessions.
#[async_trait]
pub trait ProviderCliTransport: Send + Sync {
    /// Checks whether `binary` resolves to an existing executable on the host.
    fn binary_exists(&self, binary: &str) -> bool;

    /// Runs a short-lived non-interactive CLI command (`status` or `logout`) with bounded capture.
    async fn run_command(
        &self,
        spec: CliCommandSpec,
    ) -> Result<CliCommandOutput, ProviderAuthError>;

    /// Spawns an interactive browser-OAuth CLI login process.
    async fn spawn_login(
        &self,
        spec: CliLoginSpec,
    ) -> Result<Box<dyn ProviderAuthProcess>, ProviderAuthError>;
}

/// Callback invoked asynchronously when a scoped CLI login session finishes with exit code `0`.
pub type OnScopedAuthCompletedCallback = Arc<
    dyn Fn(
            String,
            RuntimeKind,
        )
            -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send>>
        + Send
        + Sync,
>;

/// Callback invoked asynchronously when a CLI login session finishes with exit code `0`.
///
/// Awaited **before** publishing [`crate::runtime::ProviderAuthSessionState::Completed`] so the UI
/// never observes `Completed` before persistence and live registry hot-reload have finished.
/// Returning `Err(msg)` transitions the auth session to
/// [`crate::runtime::ProviderAuthSessionState::Failed`] with a redacted error.
pub type OnAuthCompletedCallback = Arc<
    dyn Fn(
            OrgId,
            RuntimeKind,
        )
            -> std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send>>
        + Send
        + Sync,
>;
