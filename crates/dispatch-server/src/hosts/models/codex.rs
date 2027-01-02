//! Live Codex model discovery over managed local supervisors and DNS-pinned external WebSockets.

use std::collections::HashSet;
use std::sync::Arc;
use std::time::Duration;

use dispatch_core::RuntimeKind;
use futures_util::{SinkExt, StreamExt};
use http::header::{AUTHORIZATION, HeaderValue};
use serde_json::{Value, json};
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use url::Url;

use crate::hosts::protocol::{AgentModelsStatus, RemoteModelsListResult};
use crate::owner::providers::validate_codex_ws_url_for_policy;
use crate::runtime::{
    ManagedCodexConfig, ManagedCodexSupervisor, build_official_status_spec, connect_pinned_ws,
    is_cli_authenticated, resolve_and_validate_ws_addrs,
};

use super::context::{
    ModelDiscoveryContext, prepare_isolated_home, remaining_budget, resolve_validated_binary,
};
use super::json_parsers::parse_codex_model_list_response;
use super::normalize::normalize_and_cap_models;
use super::sanitize::{
    MAX_CODEX_MODEL_PAGES, MAX_DISCOVERED_MODELS, looks_like_auth_error, sanitize_model_error,
};

/// Maximum WebSocket frame size accepted during Codex `model/list`.
const MAX_MODELS_WS_FRAME_BYTES: usize = 2 * 1024 * 1024;

pub(super) async fn discover_codex_managed_local(
    ctx: &ModelDiscoveryContext,
    secrets: &[&str],
    deadline: tokio::time::Instant,
) -> RemoteModelsListResult {
    let binary = match resolve_validated_binary(ctx) {
        Ok(b) => b,
        Err(res) => return res,
    };
    let isolated_home = match prepare_isolated_home(ctx) {
        Ok(dir) => dir,
        Err(res) => return res,
    };
    if !ctx.cli_transport.binary_exists(&binary) {
        return RemoteModelsListResult {
            status: AgentModelsStatus::BinaryMissing,
            models: Vec::new(),
            error: Some(format!("CLI binary `{binary}` was not found on this host.")),
        };
    }

    let status_rem = match remaining_budget(deadline) {
        Ok(r) => r,
        Err(res) => return res,
    };
    let mut status_spec = build_official_status_spec(
        RuntimeKind::Codex,
        binary.clone(),
        Some(isolated_home.clone()),
    );
    status_spec.timeout = status_spec.timeout.min(status_rem);
    let authenticated = match ctx.cli_transport.run_command(status_spec).await {
        Ok(out) => is_cli_authenticated(RuntimeKind::Codex, &out),
        Err(err) => {
            return RemoteModelsListResult {
                status: AgentModelsStatus::Error,
                models: Vec::new(),
                error: Some(sanitize_model_error(
                    &format!("Failed probing harness auth status: {err}"),
                    secrets,
                )),
            };
        }
    };

    let sup_cfg = ManagedCodexConfig {
        binary,
        isolated_home_dir: Some(isolated_home),
        mcp_bin: ctx.mcp_bin.clone(),
        ..ManagedCodexConfig::default()
    };

    if authenticated {
        let (supervisor, prev) = {
            let mut map = ctx
                .managed_codex_agents
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            if let Some(existing) = map.get(&ctx.agent_id)
                && existing.config() == &sup_cfg
            {
                (Arc::clone(existing), None)
            } else {
                let fresh = Arc::new(
                    ManagedCodexSupervisor::with_transport(
                        sup_cfg,
                        Arc::clone(&ctx.codex_transport),
                    )
                    .with_tracked_ports(Arc::clone(&ctx.active_managed_ports)),
                );
                let old = map.insert(ctx.agent_id.clone(), Arc::clone(&fresh));
                (fresh, old)
            }
        };
        if let Some(old) = prev {
            old.shutdown().await;
        }

        let start_rem = match remaining_budget(deadline) {
            Ok(r) => r,
            Err(res) => return res,
        };
        let (ws_url, auth_token) =
            match tokio::time::timeout(start_rem, supervisor.ensure_ws_endpoint()).await {
                Ok(Ok(ep)) => ep,
                Ok(Err(err)) => {
                    return RemoteModelsListResult {
                        status: AgentModelsStatus::Error,
                        models: Vec::new(),
                        error: Some(sanitize_model_error(
                            &format!("Failed starting managed Codex app-server: {err}"),
                            secrets,
                        )),
                    };
                }
                Err(_) => {
                    return RemoteModelsListResult {
                        status: AgentModelsStatus::Error,
                        models: Vec::new(),
                        error: Some(
                            "Timed out while starting managed Codex app-server.".to_string(),
                        ),
                    };
                }
            };

        let rem = match remaining_budget(deadline) {
            Ok(r) => r,
            Err(res) => return res,
        };
        let token_str = auth_token.as_ref().map(|t| t.expose());
        return codex_ws_list_models(&ws_url, token_str, true, &[], rem).await;
    }

    // Unauthenticated path: `codex app-server` often serves its full model catalog before OAuth
    // sign-in. Query via an ephemeral supervisor (never stored in `ctx.managed_codex_agents`) and
    // always shut it down before returning; fall back cleanly to `AuthRequired` if empty or failed.
    let ephemeral =
        ManagedCodexSupervisor::with_transport(sup_cfg, Arc::clone(&ctx.codex_transport))
            .with_tracked_ports(Arc::clone(&ctx.active_managed_ports));

    let auth_required_fallback = || RemoteModelsListResult {
        status: AgentModelsStatus::AuthRequired,
        models: Vec::new(),
        error: Some(
            "Sign in to this agent's harness first to discover available models.".to_string(),
        ),
    };

    let Ok(start_rem) = remaining_budget(deadline) else {
        ephemeral.shutdown().await;
        return auth_required_fallback();
    };
    let ep_res = tokio::time::timeout(start_rem, ephemeral.ensure_ws_endpoint()).await;
    let outcome = match ep_res {
        Ok(Ok((ws_url, auth_token))) => match remaining_budget(deadline) {
            Ok(rem) => {
                let token_str = auth_token.as_ref().map(|t| t.expose());
                let listed = codex_ws_list_models(&ws_url, token_str, true, &[], rem).await;
                if listed.status == AgentModelsStatus::Ok && !listed.models.is_empty() {
                    RemoteModelsListResult {
                        status: AgentModelsStatus::Ok,
                        models: listed.models,
                        error: None,
                    }
                } else {
                    auth_required_fallback()
                }
            }
            Err(_) => auth_required_fallback(),
        },
        _ => auth_required_fallback(),
    };
    ephemeral.shutdown().await;
    outcome
}

pub(super) async fn discover_codex_external_ws(
    ctx: &ModelDiscoveryContext,
    secrets: &[&str],
    deadline: tokio::time::Instant,
) -> RemoteModelsListResult {
    let Some(ws_url) = ctx
        .ws_url
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return RemoteModelsListResult {
            status: AgentModelsStatus::AuthRequired,
            models: Vec::new(),
            error: Some("Codex external WebSocket URL is not configured.".to_string()),
        };
    };

    let managed_ports: Vec<u16> = ctx
        .active_managed_ports
        .lock()
        .unwrap_or_else(|e| e.into_inner())
        .keys()
        .copied()
        .collect();

    if let Err(err) = validate_codex_ws_url_for_policy(
        ws_url,
        ctx.allow_local_external_ws,
        &ctx.allowed_codex_ws_hosts,
        &managed_ports,
        true,
    )
    .await
    {
        return RemoteModelsListResult {
            status: AgentModelsStatus::Error,
            models: Vec::new(),
            error: Some(sanitize_model_error(&err.to_string(), secrets)),
        };
    }

    let rem = match remaining_budget(deadline) {
        Ok(r) => r,
        Err(res) => return res,
    };
    codex_ws_list_models(
        ws_url,
        ctx.api_secret.as_ref().map(|s| s.expose()),
        ctx.allow_local_external_ws,
        &managed_ports,
        rem,
    )
    .await
}

/// Queries Codex App Server's `model/list` JSON-RPC method over a DNS-pinned WebSocket connection,
/// paginating `nextCursor` up to [`MAX_CODEX_MODEL_PAGES`] and [`MAX_DISCOVERED_MODELS`].
pub async fn codex_ws_list_models(
    ws_url: &str,
    auth_token: Option<&str>,
    allow_local_or_private: bool,
    forbidden_loopback_ports: &[u16],
    timeout: Duration,
) -> RemoteModelsListResult {
    let secrets: Vec<&str> = auth_token.into_iter().filter(|s| !s.is_empty()).collect();
    let parsed_ws = match Url::parse(ws_url) {
        Ok(u) if matches!(u.scheme(), "ws" | "wss") => u,
        _ => {
            return RemoteModelsListResult {
                status: AgentModelsStatus::Error,
                models: Vec::new(),
                error: Some("Invalid Codex WebSocket URL.".to_string()),
            };
        }
    };

    let validated_addrs = match resolve_and_validate_ws_addrs(
        &parsed_ws,
        allow_local_or_private,
        forbidden_loopback_ports,
    )
    .await
    {
        Ok(addrs) => addrs,
        Err(reason) => {
            return RemoteModelsListResult {
                status: AgentModelsStatus::Error,
                models: Vec::new(),
                error: Some(sanitize_model_error(&reason, &secrets)),
            };
        }
    };

    let mut ws_req = match parsed_ws.as_str().into_client_request() {
        Ok(req) => req,
        Err(err) => {
            return RemoteModelsListResult {
                status: AgentModelsStatus::Error,
                models: Vec::new(),
                error: Some(sanitize_model_error(&err.to_string(), &secrets)),
            };
        }
    };
    if let Some(token) = auth_token.filter(|t| !t.is_empty()) {
        let Ok(mut val) = HeaderValue::from_str(&format!("Bearer {token}")) else {
            return RemoteModelsListResult {
                status: AgentModelsStatus::Error,
                models: Vec::new(),
                error: Some("Invalid Codex WebSocket authorization header.".to_string()),
            };
        };
        val.set_sensitive(true);
        ws_req.headers_mut().insert(AUTHORIZATION, val);
    }

    let mut ws_cfg = WebSocketConfig::default();
    ws_cfg.max_message_size = Some(MAX_MODELS_WS_FRAME_BYTES);
    ws_cfg.max_frame_size = Some(MAX_MODELS_WS_FRAME_BYTES);

    let deadline = tokio::time::Instant::now() + timeout;
    let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
    let mut ws = match connect_pinned_ws(ws_req, &validated_addrs, ws_cfg, rem).await {
        Ok(stream) => stream,
        Err(reason) => {
            let status = if looks_like_auth_error(&reason) {
                AgentModelsStatus::AuthRequired
            } else {
                AgentModelsStatus::Error
            };
            return RemoteModelsListResult {
                status,
                models: Vec::new(),
                error: Some(sanitize_model_error(&reason, &secrets)),
            };
        }
    };

    // 1. JSON-RPC `initialize` + `initialized` handshake.
    let init_msg = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "initialize",
        "params": {
            "clientInfo": {
                "name": "dispatch",
                "title": "Dispatch",
                "version": env!("CARGO_PKG_VERSION"),
            },
            "capabilities": {
                "experimentalApi": true,
            }
        }
    });
    if let Err(err) = send_ws_json(&mut ws, &init_msg, deadline).await {
        return RemoteModelsListResult {
            status: AgentModelsStatus::Error,
            models: Vec::new(),
            error: Some(sanitize_model_error(&err, &secrets)),
        };
    }
    match read_ws_jsonrpc_response(&mut ws, 1, deadline).await {
        Ok(Ok(_)) => {}
        Ok(Err(rpc_err)) => {
            let status = if looks_like_auth_error(&rpc_err) {
                AgentModelsStatus::AuthRequired
            } else {
                AgentModelsStatus::Error
            };
            let _ = tokio::time::timeout(Duration::from_millis(250), ws.close(None)).await;
            return RemoteModelsListResult {
                status,
                models: Vec::new(),
                error: Some(sanitize_model_error(&rpc_err, &secrets)),
            };
        }
        Err(err) => {
            let _ = tokio::time::timeout(Duration::from_millis(250), ws.close(None)).await;
            return RemoteModelsListResult {
                status: AgentModelsStatus::Error,
                models: Vec::new(),
                error: Some(sanitize_model_error(&err, &secrets)),
            };
        }
    }

    let initialized_notif = json!({
        "jsonrpc": "2.0",
        "method": "initialized",
        "params": {}
    });
    if let Err(err) = send_ws_json(&mut ws, &initialized_notif, deadline).await {
        let _ = tokio::time::timeout(Duration::from_millis(250), ws.close(None)).await;
        return RemoteModelsListResult {
            status: AgentModelsStatus::Error,
            models: Vec::new(),
            error: Some(sanitize_model_error(&err, &secrets)),
        };
    }

    // 2. Paginated `model/list` queries (`includeHidden: false`).
    let mut collected = Vec::new();
    let mut cursor: Option<String> = None;
    let mut seen_cursors: HashSet<String> = HashSet::new();

    for page in 0..MAX_CODEX_MODEL_PAGES {
        if collected.len() >= MAX_DISCOVERED_MODELS {
            break;
        }
        let req_id = (page as u64) + 2;
        let mut params = serde_json::Map::new();
        params.insert("includeHidden".to_string(), Value::Bool(false));
        if let Some(ref cur) = cursor {
            params.insert("cursor".to_string(), Value::String(cur.clone()));
        }
        let req_msg = json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "model/list",
            "params": Value::Object(params),
        });
        if let Err(err) = send_ws_json(&mut ws, &req_msg, deadline).await {
            let _ = tokio::time::timeout(Duration::from_millis(250), ws.close(None)).await;
            return RemoteModelsListResult {
                status: AgentModelsStatus::Error,
                models: Vec::new(),
                error: Some(sanitize_model_error(&err, &secrets)),
            };
        }

        match read_ws_jsonrpc_response(&mut ws, req_id, deadline).await {
            Ok(Ok(result_val)) => {
                collected.extend(parse_codex_model_list_response(&result_val));
                let next = result_val
                    .get("nextCursor")
                    .or_else(|| result_val.get("next_cursor"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
                match next {
                    Some(next_cur) if seen_cursors.insert(next_cur.clone()) => {
                        cursor = Some(next_cur);
                    }
                    _ => break,
                }
            }
            Ok(Err(rpc_err)) => {
                let status = if looks_like_auth_error(&rpc_err) {
                    AgentModelsStatus::AuthRequired
                } else {
                    AgentModelsStatus::Error
                };
                let _ = tokio::time::timeout(Duration::from_millis(250), ws.close(None)).await;
                return RemoteModelsListResult {
                    status,
                    models: Vec::new(),
                    error: Some(sanitize_model_error(&rpc_err, &secrets)),
                };
            }
            Err(err) => {
                let _ = tokio::time::timeout(Duration::from_millis(250), ws.close(None)).await;
                return RemoteModelsListResult {
                    status: AgentModelsStatus::Error,
                    models: Vec::new(),
                    error: Some(sanitize_model_error(&err, &secrets)),
                };
            }
        }
    }

    let _ = tokio::time::timeout(Duration::from_millis(250), ws.close(None)).await;
    RemoteModelsListResult {
        status: AgentModelsStatus::Ok,
        models: normalize_and_cap_models(collected),
        error: None,
    }
}

async fn send_ws_json(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    payload: &Value,
    deadline: tokio::time::Instant,
) -> Result<(), String> {
    let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
    if rem.is_zero() {
        return Err("Timed out sending Codex model/list request".to_string());
    }
    let text = serde_json::to_string(payload).map_err(|e| e.to_string())?;
    tokio::time::timeout(rem, ws.send(WsMessage::Text(text.into())))
        .await
        .map_err(|_| "Timed out sending Codex model/list request".to_string())?
        .map_err(|e| format!("Codex WebSocket send failed: {e}"))
}

async fn read_ws_jsonrpc_response(
    ws: &mut tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    expected_id: u64,
    deadline: tokio::time::Instant,
) -> Result<Result<Value, String>, String> {
    loop {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        if rem.is_zero() {
            return Err("Timed out awaiting Codex model/list response".to_string());
        }
        let next = tokio::time::timeout(rem, ws.next())
            .await
            .map_err(|_| "Timed out awaiting Codex model/list response".to_string())?;
        match next {
            Some(Ok(WsMessage::Text(txt))) => {
                let Ok(val) = serde_json::from_str::<Value>(txt.as_str()) else {
                    continue;
                };
                if val.get("id").and_then(Value::as_u64) != Some(expected_id) {
                    continue;
                }
                if let Some(err_obj) = val.get("error") {
                    let msg = err_obj
                        .get("message")
                        .and_then(Value::as_str)
                        .unwrap_or("Codex app-server returned an error");
                    return Ok(Err(msg.to_string()));
                }
                return Ok(Ok(val.get("result").cloned().unwrap_or(Value::Null)));
            }
            Some(Ok(WsMessage::Ping(payload))) => {
                let _ = tokio::time::timeout(
                    Duration::from_millis(500),
                    ws.send(WsMessage::Pong(payload)),
                )
                .await;
            }
            Some(Ok(WsMessage::Pong(_))) => {}
            Some(Ok(WsMessage::Close(_))) | None => {
                return Err("Codex WebSocket closed before returning model list".to_string());
            }
            Some(Ok(WsMessage::Binary(_))) | Some(Ok(WsMessage::Frame(_))) => {}
            Some(Err(err)) => {
                return Err(format!("Codex WebSocket read error: {err}"));
            }
        }
    }
}
