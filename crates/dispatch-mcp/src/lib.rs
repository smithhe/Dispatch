//! Stdio MCP bridge scaffold for Dispatch agent runtimes.
//!
//! Designed to compile as a standalone static Rust binary with zero Node.js
//! runtime dependency across Codex, Hermes, Cursor Cloud, and Antigravity hosts.

use dispatch_core::{ExecutionGuardrails, GoalGuardrails, RuntimeKind, TicketStage};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub const MCP_PROTOCOL_VERSION: &str = "2024-11-05";

#[derive(Debug, Clone, Deserialize)]
pub struct JsonRpcRequest {
    pub jsonrpc: String,
    #[serde(default)]
    pub id: Option<Value>,
    pub method: String,
    #[serde(default)]
    pub params: Option<Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct JsonRpcResponse {
    pub jsonrpc: &'static str,
    pub id: Value,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<JsonRpcError>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct JsonRpcError {
    pub code: i64,
    pub message: String,
}

#[derive(Debug, Clone)]
pub struct McpServer {
    pub server_url: String,
}

impl McpServer {
    pub fn new(server_url: impl Into<String>) -> Self {
        Self {
            server_url: server_url.into(),
        }
    }

    pub fn from_env() -> Self {
        let server_url = std::env::var("DISPATCH_SERVER_URL")
            .ok()
            .filter(|v| !v.trim().is_empty())
            .unwrap_or_else(|| "http://127.0.0.1:8080".to_string());
        Self::new(server_url)
    }

    /// Processes a single JSON-RPC 2.0 request line. Returns `None` for notifications.
    pub fn handle_line(&self, line: &str) -> Option<JsonRpcResponse> {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return None;
        }

        let request: JsonRpcRequest = match serde_json::from_str(trimmed) {
            Ok(req) => req,
            Err(err) => {
                return Some(JsonRpcResponse::error(
                    Value::Null,
                    -32700,
                    format!("parse error: {err}"),
                ));
            }
        };

        let id = request.id?;

        if request.jsonrpc != "2.0" {
            return Some(JsonRpcResponse::error(
                id,
                -32600,
                "invalid jsonrpc version; expected 2.0".to_string(),
            ));
        }

        match request.method.as_str() {
            "initialize" => Some(JsonRpcResponse::ok(
                id,
                json!({
                    "protocolVersion": MCP_PROTOCOL_VERSION,
                    "capabilities": {
                        "tools": {}
                    },
                    "serverInfo": {
                        "name": "dispatch-mcp",
                        "version": env!("CARGO_PKG_VERSION")
                    }
                }),
            )),
            "ping" => Some(JsonRpcResponse::ok(id, json!({}))),
            "tools/list" => Some(JsonRpcResponse::ok(
                id,
                json!({
                    "tools": [
                        {
                            "name": "dispatch_status",
                            "description": "Returns Dispatch MCP bridge status, supported runtimes, and canonical workflow stages.",
                            "inputSchema": {
                                "type": "object",
                                "properties": {},
                                "additionalProperties": false
                            }
                        },
                        {
                            "name": "dispatch_guardrails",
                            "description": "Returns default per-execution and goal-wide Dispatch guardrail limits.",
                            "inputSchema": {
                                "type": "object",
                                "properties": {},
                                "additionalProperties": false
                            }
                        }
                    ]
                }),
            )),
            "tools/call" => Some(self.handle_tool_call(id, request.params)),
            other => Some(JsonRpcResponse::error(
                id,
                -32601,
                format!("method not found: {other}"),
            )),
        }
    }

    fn handle_tool_call(&self, id: Value, params: Option<Value>) -> JsonRpcResponse {
        let tool_name = params
            .as_ref()
            .and_then(|value| value.get("name"))
            .and_then(Value::as_str);

        match tool_name {
            Some("dispatch_status") => {
                let payload = json!({
                    "service": "dispatch-mcp",
                    "version": env!("CARGO_PKG_VERSION"),
                    "server_url": self.server_url,
                    "stages": TicketStage::ALL,
                    "runtimes": RuntimeKind::ALL,
                });
                JsonRpcResponse::ok(
                    id,
                    json!({
                        "content": [
                            {
                                "type": "text",
                                "text": payload.to_string()
                            }
                        ]
                    }),
                )
            }
            Some("dispatch_guardrails") => {
                let payload = json!({
                    "execution": ExecutionGuardrails::default(),
                    "goal": GoalGuardrails::default(),
                });
                JsonRpcResponse::ok(
                    id,
                    json!({
                        "content": [
                            {
                                "type": "text",
                                "text": payload.to_string()
                            }
                        ]
                    }),
                )
            }
            Some(unknown) => JsonRpcResponse::error(id, -32602, format!("unknown tool: {unknown}")),
            None => JsonRpcResponse::error(id, -32602, "missing tool name".to_string()),
        }
    }
}

impl JsonRpcResponse {
    pub fn ok(id: Value, result: Value) -> Self {
        Self {
            jsonrpc: "2.0",
            id,
            result: Some(result),
            error: None,
        }
    }

    pub fn error(id: Value, code: i64, message: String) -> Self {
        Self {
            jsonrpc: "2.0",
            id,
            result: None,
            error: Some(JsonRpcError { code, message }),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn initialize_and_tools_list_respond_with_mcp_metadata() {
        let server = McpServer::new("http://127.0.0.1:8080");

        let init = server
            .handle_line(r#"{"jsonrpc":"2.0","id":1,"method":"initialize","params":{}}"#)
            .expect("initialize response");
        let init_result = init.result.expect("result");
        assert_eq!(init_result["protocolVersion"], MCP_PROTOCOL_VERSION);
        assert_eq!(init_result["serverInfo"]["name"], "dispatch-mcp");

        let list = server
            .handle_line(r#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#)
            .expect("tools/list response");
        let tools = list.result.expect("result")["tools"]
            .as_array()
            .expect("tools array")
            .clone();
        assert_eq!(tools.len(), 2);
    }

    #[test]
    fn notifications_return_no_response() {
        let server = McpServer::new("http://127.0.0.1:8080");
        assert!(
            server
                .handle_line(r#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#)
                .is_none()
        );
    }

    #[test]
    fn tool_call_returns_status_payload() {
        let server = McpServer::new("http://127.0.0.1:8080");
        let resp = server
            .handle_line(
                r#"{"jsonrpc":"2.0","id":"req-1","method":"tools/call","params":{"name":"dispatch_status","arguments":{}}}"#,
            )
            .expect("tool response");
        assert!(resp.error.is_none());
        let text = resp.result.expect("result")["content"][0]["text"]
            .as_str()
            .expect("text content")
            .to_string();
        let parsed: Value = serde_json::from_str(&text).expect("valid payload json");
        assert_eq!(parsed["service"], "dispatch-mcp");
        assert_eq!(parsed["stages"].as_array().map(Vec::len), Some(6));
    }
}
