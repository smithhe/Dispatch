//! Agent-scoped skill and model discovery.

use std::sync::Arc;

use dispatch_core::{AgentId, RuntimeKind};
use dispatch_server::auth::SecretToken;
use dispatch_server::hosts::{
    HostRpcErrorCode, HostRpcResponse, HostRpcResult, ModelDiscoveryContext,
    agent_isolated_home_dir, discover_agent_models,
};
use dispatch_server::owner::skills::discover_chat_skills_catalog_from_scoped;

use super::state::HostRuntimeExecutor;

impl HostRuntimeExecutor {
    pub(super) async fn handle_skills_list(&self, agent_id: &AgentId) -> HostRpcResult {
        let isolated_home = match agent_isolated_home_dir(&self.data_dir, agent_id) {
            Ok(p) => p,
            Err(err) => {
                return HostRpcResult::Err {
                    code: HostRpcErrorCode::BadRequest,
                    message: err.to_string(),
                    partial_text: None,
                    retryable: false,
                };
            }
        };
        let catalog = tokio::task::spawn_blocking(move || {
            // Strictly confine remote skill discovery to `<data_dir>/agents/<agent_id>/home`
            // (never scanning the daemon OS user's `$HOME` or process working directory).
            discover_chat_skills_catalog_from_scoped(None, None, None, Some(&isolated_home))
        })
        .await;
        match catalog {
            Ok(catalog) => HostRpcResult::Ok {
                payload: HostRpcResponse::SkillsList { catalog },
            },
            Err(_) => HostRpcResult::Err {
                code: HostRpcErrorCode::Internal,
                message: "skills discovery failed".to_string(),
                partial_text: None,
                retryable: true,
            },
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(super) async fn handle_models_list(
        &self,
        agent_id: &AgentId,
        runtime_kind: RuntimeKind,
        mode: String,
        binary_path: Option<String>,
        ws_url: Option<String>,
        api_base_url: Option<String>,
        api_secret: Option<String>,
    ) -> HostRpcResult {
        let result = discover_agent_models(ModelDiscoveryContext {
            agent_id: agent_id.clone(),
            runtime_kind,
            mode,
            binary_path,
            ws_url,
            api_base_url,
            api_secret: api_secret.map(SecretToken::new),
            data_dir: self.data_dir.clone(),
            mcp_bin: self.mcp_bin.clone(),
            allow_custom_binaries: self.allow_custom_binaries,
            allow_local_external_ws: self.allow_insecure_local_urls,
            allow_insecure_local_urls: self.allow_insecure_local_urls,
            allowed_codex_ws_hosts: Vec::new(),
            allowed_cursor_api_hosts: Vec::new(),
            cli_transport: Arc::clone(self.cli_transport()),
            codex_transport: Arc::clone(&self.codex_transport),
            managed_codex_agents: Arc::clone(&self.managed_codex_agents),
            active_managed_ports: Arc::clone(&self.active_managed_ports),
        })
        .await;
        HostRpcResult::Ok {
            payload: HostRpcResponse::ModelsList { result },
        }
    }
}
