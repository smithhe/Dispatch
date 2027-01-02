//! Per-agent CLI authentication, status probes, and logout.

use dispatch_core::{AgentId, RuntimeKind};
use dispatch_server::auth::SecretToken;
use dispatch_server::hosts::{
    HostRpcErrorCode, HostRpcResponse, HostRpcResult, agent_auth_scope_key,
    agent_isolated_home_dir, clear_isolated_home_contents, run_isolated_cli_logout,
};
use dispatch_server::runtime::{
    ProviderAuthError, build_official_login_spec, build_official_status_spec,
    ensure_persistent_restricted_dir_under, extract_account_hint, is_cli_authenticated,
};

use super::state::HostRuntimeExecutor;

impl HostRuntimeExecutor {
    pub(super) async fn handle_auth_probe(
        &self,
        agent_id: &AgentId,
        runtime_kind: RuntimeKind,
        binary_path: Option<String>,
    ) -> HostRpcResult {
        let binary = match self.resolve_binary(runtime_kind, binary_path.as_deref()) {
            Ok(b) => b,
            Err(msg) => {
                return HostRpcResult::Err {
                    code: HostRpcErrorCode::BadRequest,
                    message: msg.to_string(),
                    partial_text: None,
                    retryable: false,
                };
            }
        };
        if !self.cli_transport().binary_exists(&binary) {
            return HostRpcResult::Ok {
                payload: HostRpcResponse::AuthProbe {
                    binary_found: false,
                    authenticated: false,
                    account_hint: None,
                    error: Some(format!("CLI binary `{binary}` was not found on this host.")),
                },
            };
        }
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
        if let Err(err) = ensure_persistent_restricted_dir_under(&self.data_dir, &isolated_home) {
            return HostRpcResult::Err {
                code: HostRpcErrorCode::Internal,
                message: format!("failed securing isolated agent home: {err}"),
                partial_text: None,
                retryable: false,
            };
        }
        let spec = build_official_status_spec(runtime_kind, binary, Some(isolated_home));
        match self.cli_transport().run_command(spec).await {
            Ok(out) => {
                let authenticated = is_cli_authenticated(runtime_kind, &out);
                let account_hint = if authenticated {
                    extract_account_hint(runtime_kind, &out)
                } else {
                    None
                };
                HostRpcResult::Ok {
                    payload: HostRpcResponse::AuthProbe {
                        binary_found: true,
                        authenticated,
                        account_hint,
                        error: None,
                    },
                }
            }
            Err(ProviderAuthError::BinaryNotFound(bin)) => HostRpcResult::Ok {
                payload: HostRpcResponse::AuthProbe {
                    binary_found: false,
                    authenticated: false,
                    account_hint: None,
                    error: Some(format!("CLI binary `{bin}` was not found.")),
                },
            },
            Err(err) => HostRpcResult::Ok {
                payload: HostRpcResponse::AuthProbe {
                    binary_found: true,
                    authenticated: false,
                    account_hint: None,
                    error: Some(err.to_string()),
                },
            },
        }
    }

    pub(super) async fn handle_auth_start(
        &self,
        agent_id: &AgentId,
        runtime_kind: RuntimeKind,
        binary_path: Option<String>,
    ) -> HostRpcResult {
        let binary = match self.resolve_binary(runtime_kind, binary_path.as_deref()) {
            Ok(b) => b,
            Err(msg) => {
                return HostRpcResult::Err {
                    code: HostRpcErrorCode::BadRequest,
                    message: msg.to_string(),
                    partial_text: None,
                    retryable: false,
                };
            }
        };
        if !self.cli_transport().binary_exists(&binary) {
            return HostRpcResult::Err {
                code: HostRpcErrorCode::BinaryMissing,
                message: format!("CLI binary `{binary}` is not installed on this host"),
                partial_text: None,
                retryable: false,
            };
        }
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
        if let Err(err) = ensure_persistent_restricted_dir_under(&self.data_dir, &isolated_home) {
            return HostRpcResult::Err {
                code: HostRpcErrorCode::Internal,
                message: format!("failed securing isolated agent home: {err}"),
                partial_text: None,
                retryable: false,
            };
        }
        let spec = build_official_login_spec(runtime_kind, binary, Some(isolated_home));
        match self
            .auth_manager
            .start_login_scoped(agent_auth_scope_key(agent_id), spec, None)
            .await
        {
            Ok(snapshot) => HostRpcResult::Ok {
                payload: HostRpcResponse::AuthStart { snapshot },
            },
            Err(err) => map_auth_err_to_rpc(err),
        }
    }

    pub(super) async fn handle_auth_status(
        &self,
        agent_id: &AgentId,
        runtime_kind: RuntimeKind,
        binary_path: Option<String>,
    ) -> HostRpcResult {
        let snapshot = self
            .auth_manager
            .get_status_scoped(&agent_auth_scope_key(agent_id), runtime_kind);
        let probe = self
            .handle_auth_probe(agent_id, runtime_kind, binary_path)
            .await;
        let (binary_found, authenticated, account_hint) = match probe {
            HostRpcResult::Ok {
                payload:
                    HostRpcResponse::AuthProbe {
                        binary_found,
                        authenticated,
                        account_hint,
                        ..
                    },
            } => (binary_found, authenticated, account_hint),
            _ => (false, false, None),
        };
        HostRpcResult::Ok {
            payload: HostRpcResponse::AuthStatus {
                snapshot,
                binary_found,
                authenticated,
                account_hint,
            },
        }
    }

    pub(super) fn handle_auth_submit_code(
        &self,
        agent_id: &AgentId,
        runtime_kind: RuntimeKind,
        code: SecretToken,
    ) -> HostRpcResult {
        match self.auth_manager.submit_code_scoped(
            &agent_auth_scope_key(agent_id),
            runtime_kind,
            code,
        ) {
            Ok(snapshot) => HostRpcResult::Ok {
                payload: HostRpcResponse::AuthSubmitCode { snapshot },
            },
            Err(err) => map_auth_err_to_rpc(err),
        }
    }

    pub(super) async fn handle_auth_cancel(
        &self,
        agent_id: &AgentId,
        runtime_kind: RuntimeKind,
        session_id: Option<&str>,
    ) -> HostRpcResult {
        match self
            .auth_manager
            .cancel_scoped(&agent_auth_scope_key(agent_id), runtime_kind, session_id)
            .await
        {
            Ok(snapshot) => HostRpcResult::Ok {
                payload: HostRpcResponse::AuthCancel { snapshot },
            },
            Err(err) => map_auth_err_to_rpc(err),
        }
    }

    pub(super) async fn handle_auth_logout(
        &self,
        agent_id: &AgentId,
        runtime_kind: RuntimeKind,
        binary_path: Option<String>,
    ) -> HostRpcResult {
        let _ = self
            .auth_manager
            .cancel_scoped(&agent_auth_scope_key(agent_id), runtime_kind, None)
            .await;
        self.evict_agent_runtime_caches(agent_id).await;

        let binary = match self.resolve_binary(runtime_kind, binary_path.as_deref()) {
            Ok(b) => b,
            Err(msg) => {
                return HostRpcResult::Err {
                    code: HostRpcErrorCode::BadRequest,
                    message: msg.to_string(),
                    partial_text: None,
                    retryable: false,
                };
            }
        };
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
        let binary_found = self.cli_transport().binary_exists(&binary);
        if !binary_found {
            // Still wipe `<data_dir>/agents/<agent_id>/home` strictly under `data_dir` so
            // residual isolated CLI credentials are removed even when the CLI was uninstalled.
            let error = clear_isolated_home_contents(&self.data_dir, &isolated_home)
                .err()
                .map(|e| format!("failed clearing isolated agent home: {e}"));
            // Re-evict and bump generation after clearing credentials to close any concurrent turn
            // window while logout was executing.
            self.evict_agent_runtime_caches(agent_id).await;
            return HostRpcResult::Ok {
                payload: HostRpcResponse::AuthLogout {
                    signed_out: error.is_none(),
                    binary_found: false,
                    error,
                },
            };
        }
        let (signed_out, error) = run_isolated_cli_logout(
            self.cli_transport().as_ref(),
            &self.data_dir,
            &isolated_home,
            runtime_kind,
            &binary,
        )
        .await;
        // Re-evict and bump generation after CLI logout completes to close any concurrent turn
        // window while logout was executing.
        self.evict_agent_runtime_caches(agent_id).await;
        HostRpcResult::Ok {
            payload: HostRpcResponse::AuthLogout {
                signed_out,
                binary_found: true,
                error,
            },
        }
    }
}

fn map_auth_err_to_rpc(err: ProviderAuthError) -> HostRpcResult {
    let code = match err {
        ProviderAuthError::BinaryNotFound(_) => HostRpcErrorCode::BinaryMissing,
        ProviderAuthError::SessionAlreadyActive => HostRpcErrorCode::SessionAlreadyActive,
        ProviderAuthError::NoActiveSession => HostRpcErrorCode::NoActiveSession,
        ProviderAuthError::CodeInputNotSupported => HostRpcErrorCode::CodeInputNotSupported,
        ProviderAuthError::InvalidCode(_) => HostRpcErrorCode::BadRequest,
        ProviderAuthError::CommandFailed(_) => HostRpcErrorCode::Unavailable,
    };
    HostRpcResult::Err {
        code,
        message: err.to_string(),
        partial_text: None,
        retryable: false,
    }
}
