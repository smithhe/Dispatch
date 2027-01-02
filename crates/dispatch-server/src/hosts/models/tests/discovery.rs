use std::collections::HashMap;
use std::sync::{Arc, Mutex as StdMutex};
use std::time::Duration;

use dispatch_core::{AgentId, RuntimeKind};
use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message as WsMessage;

use crate::hosts::protocol::AgentModelsStatus;
#[cfg(unix)]
use crate::owner::providers::MODE_LOCAL_ACP;
use crate::owner::providers::MODE_MANAGED_LOCAL;
use crate::runtime::{
    CliCommandSpec, ManagedCodexConfig, ManagedCodexTransport, ProviderCliTransport,
};

use super::super::{ModelDiscoveryContext, codex_ws_list_models, discover_agent_models};

#[tokio::test]
async fn codex_ws_list_models_paginates_filters_hidden_and_maps_defaults() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut ws = tokio_tungstenite::accept_async(stream)
            .await
            .expect("ws accept");
        while let Some(Ok(WsMessage::Text(txt))) = ws.next().await {
            let msg: Value = serde_json::from_str(txt.as_str()).expect("json");
            let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
            let id = msg.get("id").cloned();
            match method {
                "initialize" => {
                    let resp = json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": { "serverInfo": { "name": "mock-codex" } }
                    });
                    ws.send(WsMessage::Text(resp.to_string().into()))
                        .await
                        .unwrap();
                }
                "initialized" => {}
                "model/list" => {
                    let cursor = msg
                        .get("params")
                        .and_then(|p| p.get("cursor"))
                        .and_then(Value::as_str);
                    let resp = if cursor.is_none() {
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "data": [
                                    {
                                        "id": "gpt-5.3-codex",
                                        "displayName": "GPT-5.3 Codex",
                                        "description": "Default coding model",
                                        "isDefault": true,
                                        "hidden": false
                                    },
                                    {
                                        "id": "secret-hidden-model",
                                        "displayName": "Hidden",
                                        "hidden": true
                                    }
                                ],
                                "nextCursor": "page-2"
                            }
                        })
                    } else {
                        json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "result": {
                                "data": [
                                    {
                                        "id": "gpt-5.3-codex",
                                        "displayName": "Duplicate Page 2"
                                    },
                                    {
                                        "id": "o4-mini",
                                        "displayName": "o4-mini",
                                        "isDefault": false
                                    }
                                ],
                                "nextCursor": null
                            }
                        })
                    };
                    ws.send(WsMessage::Text(resp.to_string().into()))
                        .await
                        .unwrap();
                }
                _ => {}
            }
        }
    });

    let ws_url = format!("ws://{addr}");
    let res = codex_ws_list_models(&ws_url, None, true, &[], Duration::from_secs(5)).await;
    assert_eq!(res.status, AgentModelsStatus::Ok);
    assert!(res.error.is_none());
    assert_eq!(res.models.len(), 2);
    assert_eq!(res.models[0].id, "gpt-5.3-codex");
    assert_eq!(res.models[0].display_name, "GPT-5.3 Codex");
    assert!(res.models[0].is_default);
    assert_eq!(res.models[1].id, "o4-mini");
    assert!(!res.models[1].is_default);
    let _ = server.await;
}

struct UnauthenticatedMockCli;

#[async_trait::async_trait]
impl ProviderCliTransport for UnauthenticatedMockCli {
    fn binary_exists(&self, binary: &str) -> bool {
        binary == "codex"
    }

    async fn run_command(
        &self,
        _spec: CliCommandSpec,
    ) -> Result<crate::runtime::CliCommandOutput, crate::runtime::ProviderAuthError> {
        Ok(crate::runtime::CliCommandOutput {
            exit_code: Some(1),
            stdout: "Not logged in\n".to_string(),
            stderr: String::new(),
        })
    }

    async fn spawn_login(
        &self,
        _spec: crate::runtime::CliLoginSpec,
    ) -> Result<Box<dyn crate::runtime::ProviderAuthProcess>, crate::runtime::ProviderAuthError>
    {
        Err(crate::runtime::ProviderAuthError::CommandFailed(
            "not used".to_string(),
        ))
    }
}

struct MockEphemeralCodexProcess {
    ws_url: String,
    terminated: Arc<std::sync::atomic::AtomicBool>,
}

impl crate::runtime::ManagedCodexProcess for MockEphemeralCodexProcess {
    fn ws_url(&self) -> &str {
        &self.ws_url
    }

    fn is_alive(&self) -> bool {
        !self.terminated.load(std::sync::atomic::Ordering::SeqCst)
    }

    fn terminate(&self) {
        self.terminated
            .store(true, std::sync::atomic::Ordering::SeqCst);
    }
}

struct MockEphemeralCodexTransport {
    ws_url: Option<String>,
    terminated: Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait::async_trait]
impl ManagedCodexTransport for MockEphemeralCodexTransport {
    async fn spawn(
        &self,
        _config: &ManagedCodexConfig,
    ) -> Result<Box<dyn crate::runtime::ManagedCodexProcess>, crate::runtime::ChatProviderError>
    {
        match &self.ws_url {
            Some(url) => Ok(Box::new(MockEphemeralCodexProcess {
                ws_url: url.clone(),
                terminated: Arc::clone(&self.terminated),
            })),
            None => Err(crate::runtime::ChatProviderError::Unavailable {
                reason: "spawn failed".to_string(),
                retryable: false,
            }),
        }
    }
}

#[tokio::test]
async fn discover_codex_managed_local_unauthenticated_uses_ephemeral_supervisor_without_caching() {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");

    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut ws = tokio_tungstenite::accept_async(stream)
            .await
            .expect("ws accept");
        while let Some(Ok(WsMessage::Text(txt))) = ws.next().await {
            let msg: Value = serde_json::from_str(txt.as_str()).expect("json");
            let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
            let id = msg.get("id").cloned();
            match method {
                "initialize" => {
                    let resp = json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": { "serverInfo": { "name": "mock-codex" } }
                    });
                    ws.send(WsMessage::Text(resp.to_string().into()))
                        .await
                        .unwrap();
                }
                "model/list" => {
                    let resp = json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "result": {
                            "data": [
                                {
                                    "id": "gpt-5.3-codex",
                                    "displayName": "GPT-5.3 Codex",
                                    "isDefault": true
                                }
                            ]
                        }
                    });
                    ws.send(WsMessage::Text(resp.to_string().into()))
                        .await
                        .unwrap();
                }
                _ => {}
            }
        }
    });

    let dir = tempfile::tempdir().expect("tempdir");
    let terminated = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let managed_map = Arc::new(StdMutex::new(HashMap::new()));
    let res = discover_agent_models(ModelDiscoveryContext {
        agent_id: AgentId::new("agt_unauth_codex").unwrap(),
        runtime_kind: RuntimeKind::Codex,
        mode: MODE_MANAGED_LOCAL.to_string(),
        binary_path: None,
        ws_url: None,
        api_base_url: None,
        api_secret: None,
        data_dir: dir.path().to_path_buf(),
        mcp_bin: "dispatch-mcp".to_string(),
        allow_custom_binaries: false,
        allow_local_external_ws: false,
        allow_insecure_local_urls: false,
        allowed_codex_ws_hosts: Vec::new(),
        allowed_cursor_api_hosts: Vec::new(),
        cli_transport: Arc::new(UnauthenticatedMockCli),
        codex_transport: Arc::new(MockEphemeralCodexTransport {
            ws_url: Some(format!("ws://{addr}")),
            terminated: Arc::clone(&terminated),
        }),
        managed_codex_agents: Arc::clone(&managed_map),
        active_managed_ports: Arc::new(StdMutex::new(HashMap::new())),
    })
    .await;

    assert_eq!(res.status, AgentModelsStatus::Ok);
    assert_eq!(res.models.len(), 1);
    assert_eq!(res.models[0].id, "gpt-5.3-codex");
    assert!(
        managed_map.lock().unwrap().is_empty(),
        "unauthenticated ephemeral supervisor must not be persisted in managed_codex_agents"
    );
    assert!(
        terminated.load(std::sync::atomic::Ordering::SeqCst),
        "ephemeral supervisor must be shut down before returning"
    );
    let _ = server.await;
}

#[tokio::test]
async fn discover_codex_managed_local_unauthenticated_falls_back_to_auth_required_on_empty_or_error()
 {
    let dir = tempfile::tempdir().expect("tempdir");
    let managed_map = Arc::new(StdMutex::new(HashMap::new()));

    // Case 1: Ephemeral supervisor fails to spawn -> falls back to AuthRequired.
    let res_err = discover_agent_models(ModelDiscoveryContext {
        agent_id: AgentId::new("agt_unauth_err").unwrap(),
        runtime_kind: RuntimeKind::Codex,
        mode: MODE_MANAGED_LOCAL.to_string(),
        binary_path: None,
        ws_url: None,
        api_base_url: None,
        api_secret: None,
        data_dir: dir.path().to_path_buf(),
        mcp_bin: "dispatch-mcp".to_string(),
        allow_custom_binaries: false,
        allow_local_external_ws: false,
        allow_insecure_local_urls: false,
        allowed_codex_ws_hosts: Vec::new(),
        allowed_cursor_api_hosts: Vec::new(),
        cli_transport: Arc::new(UnauthenticatedMockCli),
        codex_transport: Arc::new(MockEphemeralCodexTransport {
            ws_url: None,
            terminated: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }),
        managed_codex_agents: Arc::clone(&managed_map),
        active_managed_ports: Arc::new(StdMutex::new(HashMap::new())),
    })
    .await;
    assert_eq!(res_err.status, AgentModelsStatus::AuthRequired);
    assert!(res_err.models.is_empty());
    assert!(managed_map.lock().unwrap().is_empty());

    // Case 2: Ephemeral supervisor returns empty model list -> falls back to AuthRequired.
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let mut ws = tokio_tungstenite::accept_async(stream)
            .await
            .expect("ws accept");
        while let Some(Ok(WsMessage::Text(txt))) = ws.next().await {
            let msg: Value = serde_json::from_str(txt.as_str()).expect("json");
            let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
            let id = msg.get("id").cloned();
            if method == "initialize" {
                ws.send(WsMessage::Text(
                    json!({"jsonrpc":"2.0","id":id,"result":{}})
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();
            } else if method == "model/list" {
                ws.send(WsMessage::Text(
                    json!({"jsonrpc":"2.0","id":id,"result":{"data":[]}})
                        .to_string()
                        .into(),
                ))
                .await
                .unwrap();
            }
        }
    });
    let terminated = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let res_empty = discover_agent_models(ModelDiscoveryContext {
        agent_id: AgentId::new("agt_unauth_empty").unwrap(),
        runtime_kind: RuntimeKind::Codex,
        mode: MODE_MANAGED_LOCAL.to_string(),
        binary_path: None,
        ws_url: None,
        api_base_url: None,
        api_secret: None,
        data_dir: dir.path().to_path_buf(),
        mcp_bin: "dispatch-mcp".to_string(),
        allow_custom_binaries: false,
        allow_local_external_ws: false,
        allow_insecure_local_urls: false,
        allowed_codex_ws_hosts: Vec::new(),
        allowed_cursor_api_hosts: Vec::new(),
        cli_transport: Arc::new(UnauthenticatedMockCli),
        codex_transport: Arc::new(MockEphemeralCodexTransport {
            ws_url: Some(format!("ws://{addr}")),
            terminated: Arc::clone(&terminated),
        }),
        managed_codex_agents: Arc::clone(&managed_map),
        active_managed_ports: Arc::new(StdMutex::new(HashMap::new())),
    })
    .await;
    assert_eq!(res_empty.status, AgentModelsStatus::AuthRequired);
    assert!(res_empty.models.is_empty());
    assert!(managed_map.lock().unwrap().is_empty());
    assert!(terminated.load(std::sync::atomic::Ordering::SeqCst));
    let _ = server.await;
}

struct FailingStatusMockCli;

#[async_trait::async_trait]
impl ProviderCliTransport for FailingStatusMockCli {
    fn binary_exists(&self, binary: &str) -> bool {
        binary == "codex"
    }

    async fn run_command(
        &self,
        _spec: CliCommandSpec,
    ) -> Result<crate::runtime::CliCommandOutput, crate::runtime::ProviderAuthError> {
        Err(crate::runtime::ProviderAuthError::CommandFailed(
            "status probe timed out".to_string(),
        ))
    }

    async fn spawn_login(
        &self,
        _spec: crate::runtime::CliLoginSpec,
    ) -> Result<Box<dyn crate::runtime::ProviderAuthProcess>, crate::runtime::ProviderAuthError>
    {
        Err(crate::runtime::ProviderAuthError::CommandFailed(
            "not used".to_string(),
        ))
    }
}

#[tokio::test]
async fn discover_codex_managed_local_propagates_status_probe_transport_error() {
    let dir = tempfile::tempdir().expect("tempdir");
    let managed_map = Arc::new(StdMutex::new(HashMap::new()));
    let res = discover_agent_models(ModelDiscoveryContext {
        agent_id: AgentId::new("agt_status_err").unwrap(),
        runtime_kind: RuntimeKind::Codex,
        mode: MODE_MANAGED_LOCAL.to_string(),
        binary_path: None,
        ws_url: None,
        api_base_url: None,
        api_secret: None,
        data_dir: dir.path().to_path_buf(),
        mcp_bin: "dispatch-mcp".to_string(),
        allow_custom_binaries: false,
        allow_local_external_ws: false,
        allow_insecure_local_urls: false,
        allowed_codex_ws_hosts: Vec::new(),
        allowed_cursor_api_hosts: Vec::new(),
        cli_transport: Arc::new(FailingStatusMockCli),
        codex_transport: Arc::new(MockEphemeralCodexTransport {
            ws_url: None,
            terminated: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }),
        managed_codex_agents: Arc::clone(&managed_map),
        active_managed_ports: Arc::new(StdMutex::new(HashMap::new())),
    })
    .await;
    assert_eq!(res.status, AgentModelsStatus::Error);
    assert!(res.models.is_empty());
    assert!(
        res.error
            .as_deref()
            .unwrap_or_default()
            .contains("Failed probing harness auth status"),
        "unexpected error: {:?}",
        res.error
    );
    assert!(managed_map.lock().unwrap().is_empty());
}

#[cfg(unix)]
#[tokio::test]
async fn discover_cursor_local_prefers_acp_models_and_falls_back_to_list_models() {
    use std::os::unix::fs::PermissionsExt;

    struct AuthenticatedCursorMockCli {
        binary: String,
    }

    #[async_trait::async_trait]
    impl ProviderCliTransport for AuthenticatedCursorMockCli {
        fn binary_exists(&self, binary: &str) -> bool {
            binary == self.binary
        }

        async fn run_command(
            &self,
            spec: CliCommandSpec,
        ) -> Result<crate::runtime::CliCommandOutput, crate::runtime::ProviderAuthError> {
            if spec.args.first().map(String::as_str) == Some("--list-models") {
                return Ok(crate::runtime::CliCommandOutput {
                    exit_code: Some(0),
                    stdout: "cursor-cli-fallback - CLI Fallback Model (default)\n".to_string(),
                    stderr: String::new(),
                });
            }
            Ok(crate::runtime::CliCommandOutput {
                exit_code: Some(0),
                stdout: "Logged in as dev@example.com\n".to_string(),
                stderr: String::new(),
            })
        }

        async fn spawn_login(
            &self,
            _spec: crate::runtime::CliLoginSpec,
        ) -> Result<Box<dyn crate::runtime::ProviderAuthProcess>, crate::runtime::ProviderAuthError>
        {
            Err(crate::runtime::ProviderAuthError::CommandFailed(
                "not used".to_string(),
            ))
        }
    }

    let dir = tempfile::tempdir().expect("tempdir");

    // 1. When ACP binary succeeds, `discover_cursor_local` returns ACP `modelId`s (NOT `--list-models`).
    let acp_script = dir.path().join("mock-cursor-agent");
    std::fs::write(
        &acp_script,
        r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"authMethods":[{"id":"cursor_login"}]}}\n'
      ;;
    *'"method":"authenticate"'*)
      printf '{"jsonrpc":"2.0","id":2,"result":{"authenticated":true}}\n'
      ;;
    *'"method":"cursor/list_available_models"'*)
      printf '{"jsonrpc":"2.0","id":3,"error":{"code":-32601,"message":"Method not found"}}\n'
      ;;
    *'"method":"session/new"'*)
      printf '{"jsonrpc":"2.0","id":4,"result":{"sessionId":"s1","models":{"currentModelId":"grok-4.6[effort=high,fast=true]","availableModels":[{"modelId":"grok-4.6[effort=high,fast=true]","name":"grok-4.6"}]}}}\n'
      ;;
  esac
done
"#,
    )
    .unwrap();
    std::fs::set_permissions(&acp_script, std::fs::Permissions::from_mode(0o700)).unwrap();
    let acp_bin = acp_script.to_string_lossy().to_string();

    let acp_res = discover_agent_models(ModelDiscoveryContext {
        agent_id: AgentId::new("agt_cur_acp").unwrap(),
        runtime_kind: RuntimeKind::CursorCloud,
        mode: MODE_LOCAL_ACP.to_string(),
        binary_path: Some(acp_bin.clone()),
        ws_url: None,
        api_base_url: None,
        api_secret: None,
        data_dir: dir.path().to_path_buf(),
        mcp_bin: "dispatch-mcp".to_string(),
        allow_custom_binaries: true,
        allow_local_external_ws: false,
        allow_insecure_local_urls: false,
        allowed_codex_ws_hosts: Vec::new(),
        allowed_cursor_api_hosts: Vec::new(),
        cli_transport: Arc::new(AuthenticatedCursorMockCli { binary: acp_bin }),
        codex_transport: Arc::new(MockEphemeralCodexTransport {
            ws_url: None,
            terminated: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }),
        managed_codex_agents: Arc::new(StdMutex::new(HashMap::new())),
        active_managed_ports: Arc::new(StdMutex::new(HashMap::new())),
    })
    .await;
    assert_eq!(acp_res.status, AgentModelsStatus::Ok);
    assert_eq!(acp_res.models.len(), 1);
    assert_eq!(acp_res.models[0].id, "grok-4.6[effort=high,fast=true]");
    assert_eq!(
        acp_res.models[0].display_name,
        "grok-4.6 (effort=high, fast=true)"
    );

    // 2. When ACP probe fails (e.g. non-existent binary on disk while mock cli_transport reports it),
    //    `discover_cursor_local` falls back cleanly to `--list-models`.
    let fallback_bin = dir
        .path()
        .join("missing-acp-binary")
        .to_string_lossy()
        .to_string();
    let fallback_res = discover_agent_models(ModelDiscoveryContext {
        agent_id: AgentId::new("agt_cur_fb").unwrap(),
        runtime_kind: RuntimeKind::CursorCloud,
        mode: MODE_LOCAL_ACP.to_string(),
        binary_path: Some(fallback_bin.clone()),
        ws_url: None,
        api_base_url: None,
        api_secret: None,
        data_dir: dir.path().to_path_buf(),
        mcp_bin: "dispatch-mcp".to_string(),
        allow_custom_binaries: true,
        allow_local_external_ws: false,
        allow_insecure_local_urls: false,
        allowed_codex_ws_hosts: Vec::new(),
        allowed_cursor_api_hosts: Vec::new(),
        cli_transport: Arc::new(AuthenticatedCursorMockCli {
            binary: fallback_bin,
        }),
        codex_transport: Arc::new(MockEphemeralCodexTransport {
            ws_url: None,
            terminated: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }),
        managed_codex_agents: Arc::new(StdMutex::new(HashMap::new())),
        active_managed_ports: Arc::new(StdMutex::new(HashMap::new())),
    })
    .await;
    assert_eq!(fallback_res.status, AgentModelsStatus::Ok);
    assert_eq!(fallback_res.models.len(), 1);
    assert_eq!(fallback_res.models[0].id, "cursor-cli-fallback");
}

#[cfg(unix)]
#[tokio::test]
async fn discover_cursor_local_returns_auth_required_without_falling_back_to_list_models() {
    use std::os::unix::fs::PermissionsExt;
    use std::sync::atomic::{AtomicBool, Ordering};

    struct TrackingCursorMockCli {
        binary: String,
        called_list_models: Arc<AtomicBool>,
    }

    #[async_trait::async_trait]
    impl ProviderCliTransport for TrackingCursorMockCli {
        fn binary_exists(&self, binary: &str) -> bool {
            binary == self.binary
        }

        async fn run_command(
            &self,
            spec: CliCommandSpec,
        ) -> Result<crate::runtime::CliCommandOutput, crate::runtime::ProviderAuthError> {
            if spec.args.first().map(String::as_str) == Some("--list-models") {
                self.called_list_models.store(true, Ordering::SeqCst);
                return Ok(crate::runtime::CliCommandOutput {
                    exit_code: Some(0),
                    stdout: "cursor-cli-slug - Should Not Mask Auth Error\n".to_string(),
                    stderr: String::new(),
                });
            }
            Ok(crate::runtime::CliCommandOutput {
                exit_code: Some(0),
                stdout: "Logged in as dev@example.com\n".to_string(),
                stderr: String::new(),
            })
        }

        async fn spawn_login(
            &self,
            _spec: crate::runtime::CliLoginSpec,
        ) -> Result<Box<dyn crate::runtime::ProviderAuthProcess>, crate::runtime::ProviderAuthError>
        {
            Err(crate::runtime::ProviderAuthError::CommandFailed(
                "not used".to_string(),
            ))
        }
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let acp_script = dir.path().join("mock-cursor-unauth");
    std::fs::write(
        &acp_script,
        r#"#!/bin/sh
while IFS= read -r line; do
  case "$line" in
    *'"method":"initialize"'*)
      printf '{"jsonrpc":"2.0","id":1,"result":{"protocolVersion":1,"authMethods":[{"id":"cursor_login"}]}}\n'
      ;;
    *'"method":"authenticate"'*)
      printf '{"jsonrpc":"2.0","id":2,"error":{"code":-32001,"message":"Authentication required: please log in"}}\n'
      ;;
  esac
done
"#,
    )
    .unwrap();
    std::fs::set_permissions(&acp_script, std::fs::Permissions::from_mode(0o700)).unwrap();
    let acp_bin = acp_script.to_string_lossy().to_string();
    let called_list_models = Arc::new(AtomicBool::new(false));

    let res = discover_agent_models(ModelDiscoveryContext {
        agent_id: AgentId::new("agt_cur_auth_err").unwrap(),
        runtime_kind: RuntimeKind::CursorCloud,
        mode: MODE_LOCAL_ACP.to_string(),
        binary_path: Some(acp_bin.clone()),
        ws_url: None,
        api_base_url: None,
        api_secret: None,
        data_dir: dir.path().to_path_buf(),
        mcp_bin: "dispatch-mcp".to_string(),
        allow_custom_binaries: true,
        allow_local_external_ws: false,
        allow_insecure_local_urls: false,
        allowed_codex_ws_hosts: Vec::new(),
        allowed_cursor_api_hosts: Vec::new(),
        cli_transport: Arc::new(TrackingCursorMockCli {
            binary: acp_bin,
            called_list_models: Arc::clone(&called_list_models),
        }),
        codex_transport: Arc::new(MockEphemeralCodexTransport {
            ws_url: None,
            terminated: Arc::new(std::sync::atomic::AtomicBool::new(false)),
        }),
        managed_codex_agents: Arc::new(StdMutex::new(HashMap::new())),
        active_managed_ports: Arc::new(StdMutex::new(HashMap::new())),
    })
    .await;

    assert_eq!(res.status, AgentModelsStatus::AuthRequired);
    assert!(res.models.is_empty());
    assert_eq!(
        res.error.as_deref(),
        Some("Sign in to Cursor for this agent to discover models.")
    );
    assert!(
        !called_list_models.load(Ordering::SeqCst),
        "discover_cursor_local must not fall back to --list-models on ACP auth error"
    );
}
