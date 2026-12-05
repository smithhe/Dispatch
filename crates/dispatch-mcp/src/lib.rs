//! Stdio MCP bridge scaffold for Dispatch agent runtimes.
//!
//! Designed to compile as a standalone static Rust binary with zero Node.js
//! runtime dependency across Codex, Hermes, Cursor Cloud, and Antigravity hosts.

use std::borrow::Cow;

use dispatch_core::{ExecutionGuardrails, GoalGuardrails, RuntimeKind, TicketStage};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

pub const MCP_PROTOCOL_VERSION: &str = "2024-11-05";

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct JsonRpcResponse {
    pub jsonrpc: Cow<'static, str>,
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
        let raw = std::env::var("DISPATCH_SERVER_URL").ok();
        Self::new(Self::resolve_server_url(raw.as_deref()))
    }

    fn resolve_server_url(raw: Option<&str>) -> String {
        raw.map(str::trim)
            .filter(|v| !v.is_empty())
            .unwrap_or("http://127.0.0.1:8080")
            .to_string()
    }

    /// Processes a single JSON-RPC 2.0 request line. Returns `None` only for valid notifications
    /// (requests with valid `jsonrpc: "2.0"` and `method` where `id` is omitted).
    pub fn handle_line(&self, line: &str) -> Option<JsonRpcResponse> {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            return None;
        }

        let raw: Value = match serde_json::from_str(trimmed) {
            Ok(value) => value,
            Err(err) => {
                return Some(JsonRpcResponse::error(
                    Value::Null,
                    -32700,
                    format!("parse error: {err}"),
                ));
            }
        };

        let Some(obj) = raw.as_object() else {
            return Some(JsonRpcResponse::error(
                Value::Null,
                -32600,
                "invalid request: expected JSON object".to_string(),
            ));
        };

        // Per MCP 2024-11-05 (`RequestId = string | integer`), absent `id` indicates a
        // notification, while explicit `null`, floats, or other types are invalid requests.
        let id_field = match obj.get("id") {
            None => None,
            Some(id @ Value::String(_)) => Some(id.clone()),
            Some(id @ Value::Number(n)) if n.is_i64() || n.is_u64() => Some(id.clone()),
            Some(_) => {
                return Some(JsonRpcResponse::error(
                    Value::Null,
                    -32600,
                    "invalid request: id must be a string or integer".to_string(),
                ));
            }
        };

        let response_id = id_field.clone().unwrap_or(Value::Null);

        if obj.get("jsonrpc").and_then(Value::as_str) != Some("2.0") {
            return Some(JsonRpcResponse::error(
                response_id,
                -32600,
                "invalid request: jsonrpc must be \"2.0\"".to_string(),
            ));
        }

        let Some(method) = obj.get("method").and_then(Value::as_str) else {
            return Some(JsonRpcResponse::error(
                response_id,
                -32600,
                "invalid request: method must be a string".to_string(),
            ));
        };

        let params = match obj.get("params") {
            None => None,
            Some(p @ (Value::Object(_) | Value::Array(_))) => Some(p),
            Some(_) => {
                return Some(JsonRpcResponse::error(
                    response_id,
                    -32600,
                    "invalid request: params must be an object or array".to_string(),
                ));
            }
        };

        // Absent `id` on a valid JSON-RPC 2.0 request is a notification: no response is sent.
        let id = id_field?;

        match method {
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
            "tools/call" => Some(self.handle_tool_call(id, params)),
            other => Some(JsonRpcResponse::error(
                id,
                -32601,
                format!("method not found: {other}"),
            )),
        }
    }

    fn handle_tool_call(&self, id: Value, params: Option<&Value>) -> JsonRpcResponse {
        let tool_name = params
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
            jsonrpc: Cow::Borrowed("2.0"),
            id,
            result: Some(result),
            error: None,
        }
    }

    pub fn error(id: Value, code: i64, message: String) -> Self {
        Self {
            jsonrpc: Cow::Borrowed("2.0"),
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
    fn explicit_null_and_float_ids_are_rejected_with_invalid_request() {
        let server = McpServer::new("http://127.0.0.1:8080");
        let null_resp = server
            .handle_line(r#"{"jsonrpc":"2.0","id":null,"method":"ping"}"#)
            .expect("explicit null id must receive -32600 response");
        assert_eq!(null_resp.id, Value::Null);
        assert!(null_resp.result.is_none());
        assert_eq!(null_resp.error.expect("error").code, -32600);

        let float_resp = server
            .handle_line(r#"{"jsonrpc":"2.0","id":1.5,"method":"ping"}"#)
            .expect("float id must receive -32600 response");
        assert_eq!(float_resp.id, Value::Null);
        assert!(float_resp.result.is_none());
        assert_eq!(float_resp.error.expect("error").code, -32600);
    }

    #[test]
    fn resolve_server_url_trims_whitespace_and_falls_back_on_blank() {
        assert_eq!(
            McpServer::resolve_server_url(Some("  http://localhost:9000 \n")),
            "http://localhost:9000"
        );
        assert_eq!(
            McpServer::resolve_server_url(Some("   ")),
            "http://127.0.0.1:8080"
        );
        assert_eq!(McpServer::resolve_server_url(None), "http://127.0.0.1:8080");
    }

    #[test]
    fn syntax_errors_return_32700_and_invalid_shapes_return_32600() {
        let server = McpServer::new("http://127.0.0.1:8080");

        let syntax_err = server
            .handle_line("{not-json")
            .expect("syntax error response");
        assert_eq!(syntax_err.error.expect("error").code, -32700);
        assert_eq!(syntax_err.id, Value::Null);

        let non_object = server.handle_line("[]").expect("non-object response");
        assert_eq!(non_object.error.expect("error").code, -32600);

        let missing_method = server
            .handle_line(r#"{"jsonrpc":"2.0","id":7}"#)
            .expect("invalid request response");
        assert_eq!(missing_method.id, json!(7));
        assert_eq!(missing_method.error.expect("error").code, -32600);

        let bad_version_no_id = server
            .handle_line(r#"{"jsonrpc":"1.0","method":"notifications/initialized"}"#)
            .expect("invalid version without id must return -32600");
        assert_eq!(bad_version_no_id.id, Value::Null);
        assert_eq!(bad_version_no_id.error.expect("error").code, -32600);
    }

    #[test]
    fn response_can_deserialize_from_owned_string() {
        let owned = serde_json::to_string(&JsonRpcResponse::ok(json!(42), json!({"ok": true})))
            .expect("serialize");
        let decoded: JsonRpcResponse = serde_json::from_str(&owned).expect("deserialize owned");
        assert_eq!(decoded.jsonrpc, "2.0");
        assert_eq!(decoded.id, json!(42));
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
