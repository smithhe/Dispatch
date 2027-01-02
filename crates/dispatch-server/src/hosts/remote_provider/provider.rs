//! Configuration and provider wrapper for remote host harness execution.

use std::fmt;
use std::time::Duration;

use dispatch_core::{AgentId, HostId, RuntimeKind};

use crate::hosts::registry::HostRegistry;

pub(super) const CONTROL_RPC_TIMEOUT: Duration = Duration::from_secs(15);
const DEFAULT_TURN_RPC_TIMEOUT_GRACE: Duration = Duration::from_secs(15);

/// Configuration for executing an agent's single harness on a linked remote host.
#[derive(Clone)]
pub struct RemoteHostProviderConfig {
    pub host_id: HostId,
    pub host_name: String,
    pub agent_id: AgentId,
    pub runtime_kind: RuntimeKind,
    pub mode: String,
    pub binary_path: Option<String>,
    pub ws_url: Option<String>,
    pub api_base_url: Option<String>,
    /// Optional explicit API key / external WS token (NEVER a CLI OAuth token).
    pub api_secret: Option<String>,
}

impl fmt::Debug for RemoteHostProviderConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteHostProviderConfig")
            .field("host_id", &self.host_id)
            .field("host_name", &self.host_name)
            .field("agent_id", &self.agent_id)
            .field("runtime_kind", &self.runtime_kind)
            .field("mode", &self.mode)
            .field("has_api_secret", &self.api_secret.is_some())
            .finish()
    }
}

/// [`crate::runtime::HarnessProvider`] delegating turn execution over a live `dispatch-host` WebSocket tunnel.
#[derive(Clone)]
pub struct RemoteHostHarnessProvider {
    pub(super) config: RemoteHostProviderConfig,
    pub(super) registry: HostRegistry,
    pub(super) rpc_timeout_grace: Duration,
}

impl fmt::Debug for RemoteHostHarnessProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RemoteHostHarnessProvider")
            .field("config", &self.config)
            .finish()
    }
}

impl RemoteHostHarnessProvider {
    pub fn new(config: RemoteHostProviderConfig, registry: HostRegistry) -> Self {
        Self {
            config,
            registry,
            rpc_timeout_grace: DEFAULT_TURN_RPC_TIMEOUT_GRACE,
        }
    }

    #[cfg(test)]
    pub fn with_rpc_timeout_grace(mut self, grace: Duration) -> Self {
        self.rpc_timeout_grace = grace;
        self
    }
}
