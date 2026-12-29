//! Official `rmcp` stdio MCP server implementation for `dispatch-mcp`.

use std::io::ErrorKind;

use rmcp::handler::server::router::tool::ToolRouter;
use rmcp::handler::server::wrapper::Parameters;
use rmcp::model::{
    CallToolResult, ContentBlock, Implementation, ServerCapabilities,
    ServerConfig as McpServerConfig,
};
use rmcp::service::ServerInitializeError;
use rmcp::transport::async_rw::AsyncRwTransport;
use rmcp::transport::io::stdio_pipes;
use rmcp::{
    ErrorData as McpError, RoleServer, ServerHandler, ServiceExt, tool, tool_handler, tool_router,
};
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite};

use crate::client::{DispatchWorkerClient, WorkerClientError};
use crate::config::McpConfig;
use crate::tools::{
    AskQuestionBody, AskQuestionParams, CloseAgentRoomBody, CloseAgentRoomParams, ConsultAgentBody,
    ConsultAgentParams, CreateChildTicketBody, CreateChildTicketParams, EscalateToOwnerBody,
    EscalateToOwnerParams, GetTaskContextParams, InviteToRoomBody, InviteToRoomParams,
    ListReachableAgentsParams, OpenAgentRoomBody, OpenAgentRoomParams, PostRoomMessageBody,
    PostRoomMessageParams, ProgressBody, ReportPrBody, ReportPrParams, ReportProgressParams,
    StatusParams, UploadArtifactBody, UploadArtifactParams,
};

/// Exact set of MCP tools exposed when `DISPATCH_COMMS_ROOM_ID` is set (room-scoped turns).
pub const COMMS_ROOM_SCOPED_TOOLS: &[&str] = &[
    "list_reachable_agents",
    "post_room_message",
    "invite_to_room",
    "escalate_to_owner",
    "close_agent_room",
];

/// Official `rmcp` MCP server bridging stdio tool calls to Dispatch's authenticated worker API.
#[derive(Debug, Clone)]
pub struct DispatchMcpServer {
    client: DispatchWorkerClient,
    tool_router: ToolRouter<Self>,
    comms_room_scoped: bool,
}

impl DispatchMcpServer {
    /// Builds a [`DispatchMcpServer`] from validated [`McpConfig`].
    pub fn from_config(config: &McpConfig) -> Result<Self, WorkerClientError> {
        let client = DispatchWorkerClient::from_config(config)?;
        Ok(Self::with_client_and_scope(
            client,
            config.is_comms_room_scoped(),
        ))
    }

    /// Builds a [`DispatchMcpServer`] wrapping an existing [`DispatchWorkerClient`].
    pub fn with_client(client: DispatchWorkerClient) -> Self {
        Self::with_client_and_scope(client, false)
    }

    /// Builds a [`DispatchMcpServer`] wrapping an existing [`DispatchWorkerClient`] with optional
    /// comms-room tool scoping (exposing only [`COMMS_ROOM_SCOPED_TOOLS`] when `true`).
    pub fn with_client_and_scope(client: DispatchWorkerClient, comms_room_scoped: bool) -> Self {
        let mut tool_router = Self::tool_router();
        if comms_room_scoped {
            tool_router
                .map
                .retain(|name, _| COMMS_ROOM_SCOPED_TOOLS.contains(&name.as_ref()));
        }
        Self {
            client,
            tool_router,
            comms_room_scoped,
        }
    }

    /// Exposes the registered tool metadata for diagnostics and schema tests.
    pub fn list_registered_tools(&self) -> Vec<rmcp::model::Tool> {
        self.tool_router.list_all()
    }
}

#[tool_router(router = tool_router)]
impl DispatchMcpServer {
    /// Returns Dispatch MCP bridge version, server capabilities, and authenticated worker identity.
    #[tool(
        name = "dispatch_status",
        description = "Returns Dispatch MCP bridge version, server capabilities, and authenticated worker identity."
    )]
    pub async fn dispatch_status(
        &self,
        Parameters(_params): Parameters<StatusParams>,
    ) -> Result<CallToolResult, McpError> {
        let identity = self.client.worker_me().await.map_err(map_client_error)?;
        let server_meta = self.client.get_meta().await.map_err(map_client_error)?;
        let payload = json!({
            "bridge": {
                "service": "dispatch-mcp",
                "version": env!("CARGO_PKG_VERSION"),
                "server_url": self.client.server_url(),
            },
            "worker": identity,
            "server": server_meta,
        });
        ok_json_result(&payload)
    }

    /// Fetches authorized task context, workflow stage, effective policy scope, stop/hold directives, and pending questions.
    #[tool(
        name = "dispatch_get_task_context",
        description = "Fetches authorized task metadata, workflow stage, effective policy scope, active execution ID, stop/hold directives, and pending questions."
    )]
    pub async fn dispatch_get_task_context(
        &self,
        Parameters(params): Parameters<GetTaskContextParams>,
    ) -> Result<CallToolResult, McpError> {
        let response = self
            .client
            .get_task_context(&params.ticket_id)
            .await
            .map_err(map_client_error)?;
        ok_json_result(&response)
    }

    /// Records a worker progress heartbeat and returns immediate stop/hold/checkpoint directives.
    #[tool(
        name = "dispatch_report_progress",
        description = "Records a worker heartbeat, progress note, and non-negative elapsed delta, returning immediate stop/hold/checkpoint directives."
    )]
    pub async fn dispatch_report_progress(
        &self,
        Parameters(params): Parameters<ReportProgressParams>,
    ) -> Result<CallToolResult, McpError> {
        let body = ProgressBody {
            note: &params.note,
            elapsed_secs_delta: params.elapsed_secs_delta,
            execution_id: params.execution_id.as_deref(),
            percent_complete: params.percent_complete,
            idempotency_key: params.idempotency_key.as_deref(),
        };
        let response = self
            .client
            .report_progress(&params.ticket_id, &body)
            .await
            .map_err(map_client_error)?;
        ok_json_result(&response)
    }

    /// Opens a clarification question and Decision Inbox card bound to the task and worker agent.
    #[tool(
        name = "dispatch_ask_question",
        description = "Creates a pending clarification question and Decision Inbox card bound to the ticket and worker agent."
    )]
    pub async fn dispatch_ask_question(
        &self,
        Parameters(params): Parameters<AskQuestionParams>,
    ) -> Result<CallToolResult, McpError> {
        let body = AskQuestionBody {
            question: &params.question,
            title: params.title.as_deref(),
            options: &params.options,
            execution_id: params.execution_id.as_deref(),
        };
        let response = self
            .client
            .ask_question(&params.ticket_id, &body)
            .await
            .map_err(map_client_error)?;
        ok_json_result(&response)
    }

    /// Validates an addressable peer/subordinate agent in the org roster and records a structured consultation request.
    #[tool(
        name = "dispatch_consult_agent",
        description = "Validates an addressable target agent in the organization roster and records a structured consultation request."
    )]
    pub async fn dispatch_consult_agent(
        &self,
        Parameters(params): Parameters<ConsultAgentParams>,
    ) -> Result<CallToolResult, McpError> {
        let body = ConsultAgentBody {
            target_agent_id: &params.target_agent_id,
            topic: &params.topic,
            prompt: &params.prompt,
            required_actions: &params.required_actions,
        };
        let response = self
            .client
            .consult_agent(&params.ticket_id, &body)
            .await
            .map_err(map_client_error)?;
        ok_json_result(&response)
    }

    /// Creates a bounded child ticket under the same org/product/project with verified scope attenuation.
    #[tool(
        name = "dispatch_create_child_ticket",
        description = "Creates a bounded child ticket under the same org, product, and project while enforcing monotonic scope attenuation."
    )]
    pub async fn dispatch_create_child_ticket(
        &self,
        Parameters(params): Parameters<CreateChildTicketParams>,
    ) -> Result<CallToolResult, McpError> {
        let body = CreateChildTicketBody {
            title: &params.title,
            description: &params.description,
            kind: params.kind.as_deref(),
            assigned_agent_id: params.assigned_agent_id.as_deref(),
            scope: params.scope.as_ref(),
        };
        let response = self
            .client
            .create_child_ticket(&params.ticket_id, &body)
            .await
            .map_err(map_client_error)?;
        ok_json_result(&response)
    }

    /// Uploads a bounded artifact payload through Dispatch's server-side redaction pipeline.
    #[tool(
        name = "dispatch_upload_artifact",
        description = "Uploads a bounded evidence or verbose_log artifact through Dispatch's server-side secret redaction pipeline."
    )]
    pub async fn dispatch_upload_artifact(
        &self,
        Parameters(params): Parameters<UploadArtifactParams>,
    ) -> Result<CallToolResult, McpError> {
        let body = UploadArtifactBody {
            category: &params.category,
            file_name: &params.file_name,
            content_type: &params.content_type,
            body: &params.body,
            encoding: params.encoding.as_deref(),
            label: params.label.as_deref(),
            execution_id: params.execution_id.as_deref(),
        };
        let response = self
            .client
            .upload_artifact(&params.ticket_id, &body)
            .await
            .map_err(map_client_error)?;
        ok_json_result(&response)
    }

    /// Reports a pull request for the task, validating repository policy scope and creating or advancing its review gate.
    #[tool(
        name = "dispatch_report_pr",
        description = "Validates repository policy scope and creates or advances the ticket's SHA-bound pull-request review gate."
    )]
    pub async fn dispatch_report_pr(
        &self,
        Parameters(params): Parameters<ReportPrParams>,
    ) -> Result<CallToolResult, McpError> {
        let body = ReportPrBody {
            repository: &params.repository,
            pr_number: params.pr_number,
            head_sha: &params.head_sha,
            base_branch: &params.base_branch,
            pr_url: &params.pr_url,
        };
        let response = self
            .client
            .report_pr(&params.ticket_id, &body)
            .await
            .map_err(map_client_error)?;
        ok_json_result(&response)
    }

    /// Lists active same-organization agents reachable under the fail-closed communication topology.
    #[tool(
        name = "list_reachable_agents",
        description = "Lists active agents in your organization that you are authorized to contact under the communication topology, along with your team lead / executive capabilities."
    )]
    pub async fn list_reachable_agents(
        &self,
        Parameters(_params): Parameters<ListReachableAgentsParams>,
    ) -> Result<CallToolResult, McpError> {
        let response = self
            .client
            .list_reachable_agents()
            .await
            .map_err(map_client_error)?;
        ok_json_result(&response)
    }

    /// Opens a read-only multi-agent communication room with authorized participants and posts the opening message.
    #[tool(
        name = "open_agent_room",
        description = "Opens a structured read-only multi-agent communication room with topology-authorized participants, posts the initial message, and triggers async @mention turns (max 2 mentions)."
    )]
    pub async fn open_agent_room(
        &self,
        Parameters(params): Parameters<OpenAgentRoomParams>,
    ) -> Result<CallToolResult, McpError> {
        let env_parent_chat = std::env::var("DISPATCH_CHAT_SESSION_ID")
            .ok()
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let parent_chat = params
            .parent_chat_session_id
            .as_deref()
            .or(env_parent_chat.as_deref());
        let body = OpenAgentRoomBody {
            title: &params.title,
            topic: params.topic.as_deref(),
            participant_agent_ids: &params.participant_agent_ids,
            initial_message: &params.initial_message,
            mentioned_agent_ids: &params.mentioned_agent_ids,
            parent_chat_session_id: parent_chat,
            product_id: params.product_id.as_deref(),
            project_id: params.project_id.as_deref(),
            ticket_id: params.ticket_id.as_deref(),
        };
        let response = self
            .client
            .open_agent_room(&body)
            .await
            .map_err(map_client_error)?;
        ok_json_result(&response)
    }

    /// Posts a message to an active multi-agent room with up to 2 optional `@mentions`.
    #[tool(
        name = "post_room_message",
        description = "Posts a message to an active multi-agent room. Include mentioned_agent_ids (max 2 active participants) ONLY when another participant needs to reply; omit mentions when wrapping up."
    )]
    pub async fn post_room_message(
        &self,
        Parameters(params): Parameters<PostRoomMessageParams>,
    ) -> Result<CallToolResult, McpError> {
        let body = PostRoomMessageBody {
            content: &params.content,
            mentioned_agent_ids: &params.mentioned_agent_ids,
        };
        let response = self
            .client
            .post_room_message(&params.room_id, &body)
            .await
            .map_err(map_client_error)?;
        ok_json_result(&response)
    }

    /// Invites an active agent from the inviter's own team or reporting subtree into a room (Team Lead or Executive only).
    #[tool(
        name = "invite_to_room",
        description = "Invites an active agent from your own team or reporting subtree into an existing multi-agent room (Team Leads and Executives only)."
    )]
    pub async fn invite_to_room(
        &self,
        Parameters(params): Parameters<InviteToRoomParams>,
    ) -> Result<CallToolResult, McpError> {
        let body = InviteToRoomBody {
            agent_id: &params.agent_id,
        };
        let response = self
            .client
            .invite_to_room(&params.room_id, &body)
            .await
            .map_err(map_client_error)?;
        ok_json_result(&response)
    }

    /// Escalates a multi-agent room to the human owner, pausing the room and creating a linked Decision Inbox card.
    #[tool(
        name = "escalate_to_owner",
        description = "Pauses a multi-agent room as needs_owner_input and creates a linked Decision Inbox card when a human decision is required."
    )]
    pub async fn escalate_to_owner(
        &self,
        Parameters(params): Parameters<EscalateToOwnerParams>,
    ) -> Result<CallToolResult, McpError> {
        let body = EscalateToOwnerBody {
            reason: &params.reason,
            question: params.question.as_deref(),
            options: &params.options,
        };
        let response = self
            .client
            .escalate_to_owner(&params.room_id, &body)
            .await
            .map_err(map_client_error)?;
        ok_json_result(&response)
    }

    /// Closes a multi-agent room once discussion or coordination is complete.
    #[tool(
        name = "close_agent_room",
        description = "Closes a multi-agent communication room, optionally appending a final summary message and cancelling queued turns."
    )]
    pub async fn close_agent_room(
        &self,
        Parameters(params): Parameters<CloseAgentRoomParams>,
    ) -> Result<CallToolResult, McpError> {
        let body = CloseAgentRoomBody {
            summary: params.summary.as_deref(),
        };
        let response = self
            .client
            .close_agent_room(&params.room_id, &body)
            .await
            .map_err(map_client_error)?;
        ok_json_result(&response)
    }
}

#[tool_handler(router = self.tool_router)]
impl ServerHandler for DispatchMcpServer {
    fn get_info(&self) -> McpServerConfig {
        let instructions = if self.comms_room_scoped {
            "Dispatch room-scoped worker MCP bridge. This turn is strictly restricted to the active multi-agent communication room and exposes only list_reachable_agents, post_room_message, invite_to_room, escalate_to_owner, and close_agent_room."
        } else {
            "Dispatch worker MCP bridge. Use these tools to read task context, report progress and observe stop directives, ask clarification questions, consult authorized agents, create bounded child tickets, upload redacted artifacts, report pull requests, and coordinate in read-only multi-agent communication rooms (list_reachable_agents, open_agent_room, post_room_message, invite_to_room, escalate_to_owner, close_agent_room)."
        };
        McpServerConfig::new(ServerCapabilities::builder().enable_tools().build())
            .with_server_info(Implementation::new(
                "dispatch-mcp",
                env!("CARGO_PKG_VERSION"),
            ))
            .with_instructions(instructions)
    }
}

fn ok_json_result(payload: &Value) -> Result<CallToolResult, McpError> {
    let text = serde_json::to_string(payload)
        .map_err(|_| McpError::internal_error("failed to serialize tool response", None))?;
    Ok(CallToolResult::success(vec![ContentBlock::text(text)]))
}

fn map_client_error(err: WorkerClientError) -> McpError {
    match err {
        WorkerClientError::InvalidTicketId => McpError::invalid_params(
            "invalid ticket_id format",
            Some(json!({ "code": "invalid_ticket_id", "retryable": false })),
        ),
        WorkerClientError::InvalidRoomId => McpError::invalid_params(
            "invalid room_id format",
            Some(json!({ "code": "invalid_room_id", "retryable": false })),
        ),
        WorkerClientError::Api {
            status,
            code,
            message,
        } => {
            let summary = format!("dispatch API error ({status} {code}): {message}");
            let retryable = status >= 500 || status == 429;
            let data = Some(json!({
                "http_status": status,
                "code": code,
                "retryable": retryable,
            }));
            match status {
                400 | 413 | 415 => McpError::invalid_params(summary, data),
                401 | 403 | 404 | 409 | 422 => McpError::invalid_request(summary, data),
                _ => McpError::internal_error(summary, data),
            }
        }
        WorkerClientError::Transport(detail) => McpError::internal_error(
            format!("dispatch transport error: {detail}"),
            Some(json!({ "code": "transport_error", "retryable": true })),
        ),
        WorkerClientError::ResponseTooLarge => McpError::internal_error(
            "dispatch-server response exceeded maximum size",
            Some(json!({ "code": "response_too_large", "retryable": false })),
        ),
        WorkerClientError::InvalidResponseJson => McpError::internal_error(
            "dispatch-server returned invalid JSON",
            Some(json!({ "code": "invalid_response_json", "retryable": true })),
        ),
        WorkerClientError::ClientBuild => McpError::internal_error(
            "failed to initialize dispatch HTTP client",
            Some(json!({ "code": "client_build", "retryable": false })),
        ),
    }
}

/// Serves [`DispatchMcpServer`] over an arbitrary async reader/writer pair with a bounded
/// JSON-RPC line limit, returning `Ok(())` cleanly on EOF or [`ErrorKind::BrokenPipe`].
pub async fn serve_async_rw<R, W>(
    server: DispatchMcpServer,
    reader: R,
    writer: W,
    max_frame_bytes: usize,
) -> anyhow::Result<()>
where
    R: AsyncRead + Send + Unpin + 'static,
    W: AsyncWrite + Send + Unpin + 'static,
{
    let transport: AsyncRwTransport<RoleServer, R, W> =
        AsyncRwTransport::new(reader, writer).with_max_line_length(max_frame_bytes);

    let running = match server.serve(transport).await {
        Ok(running) => running,
        Err(err) if is_benign_shutdown(&err) => {
            tracing::debug!("MCP stdio peer closed before completing initialization");
            return Ok(());
        }
        Err(err) => return Err(anyhow::anyhow!("MCP server initialization failed: {err}")),
    };

    match running.waiting().await {
        Ok(_quit_reason) => Ok(()),
        Err(err) => Err(anyhow::anyhow!("MCP stdio runtime task failed: {err}")),
    }
}

/// Serves [`DispatchMcpServer`] over standard input/output using `rmcp`'s stdio transport.
pub async fn serve_stdio(server: DispatchMcpServer, max_frame_bytes: usize) -> anyhow::Result<()> {
    let (reader, writer) = stdio_pipes();
    serve_async_rw(server, reader, writer, max_frame_bytes).await
}

fn is_benign_shutdown(err: &ServerInitializeError) -> bool {
    match err {
        ServerInitializeError::ConnectionClosed(_) | ServerInitializeError::Cancelled => true,
        ServerInitializeError::TransportError { error, .. } => is_benign_io_error(error),
        _ => false,
    }
}

fn is_benign_io_error(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(err);
    while let Some(e) = current {
        if let Some(io_err) = e.downcast_ref::<std::io::Error>()
            && matches!(
                io_err.kind(),
                ErrorKind::BrokenPipe | ErrorKind::UnexpectedEof | ErrorKind::ConnectionReset
            )
        {
            return true;
        }
        current = e.source();
    }
    false
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_fourteen_tools_expose_strict_additional_properties_false_schemas() {
        let cfg = McpConfig::new("http://127.0.0.1:8080", "dsp_wrk_test_token").unwrap();
        let server = DispatchMcpServer::from_config(&cfg).unwrap();
        let tools = server.list_registered_tools();
        assert_eq!(tools.len(), 14);

        let expected = [
            "dispatch_status",
            "dispatch_get_task_context",
            "dispatch_report_progress",
            "dispatch_ask_question",
            "dispatch_consult_agent",
            "dispatch_create_child_ticket",
            "dispatch_upload_artifact",
            "dispatch_report_pr",
            "list_reachable_agents",
            "open_agent_room",
            "post_room_message",
            "invite_to_room",
            "escalate_to_owner",
            "close_agent_room",
        ];
        for name in expected {
            let tool = tools
                .iter()
                .find(|t| t.name.as_ref() == name)
                .unwrap_or_else(|| panic!("missing expected MCP tool `{name}`"));
            let schema = Value::Object(tool.input_schema.as_ref().clone());
            assert_eq!(
                schema.get("type").and_then(Value::as_str),
                Some("object"),
                "tool `{name}` schema must be an object: {schema}"
            );
            assert_eq!(
                schema.get("additionalProperties").and_then(Value::as_bool),
                Some(false),
                "tool `{name}` schema must enforce additionalProperties: false: {schema}"
            );
        }
    }

    #[test]
    fn map_client_error_marks_502_server_error_retryable() {
        let err = map_client_error(WorkerClientError::Api {
            status: 502,
            code: "server_error".to_string(),
            message: "dispatch-server encountered an internal error".to_string(),
        });
        assert_eq!(err.code, rmcp::model::ErrorCode::INTERNAL_ERROR);
        let data = err.data.expect("structured error metadata");
        assert_eq!(data["http_status"], 502);
        assert_eq!(data["code"], "server_error");
        assert_eq!(data["retryable"], true);
    }

    #[test]
    fn comms_room_scoped_server_exposes_only_five_room_tools() {
        let cfg = McpConfig::new("http://127.0.0.1:8080", "dsp_wrk_room_scoped")
            .unwrap()
            .with_comms_room_scoped(true);
        let server = DispatchMcpServer::from_config(&cfg).unwrap();
        let tools = server.list_registered_tools();
        let mut names: Vec<&str> = tools.iter().map(|t| t.name.as_ref()).collect();
        names.sort_unstable();
        let mut expected = COMMS_ROOM_SCOPED_TOOLS.to_vec();
        expected.sort_unstable();
        assert_eq!(names, expected);

        for forbidden in [
            "open_agent_room",
            "dispatch_status",
            "dispatch_get_task_context",
            "dispatch_create_child_ticket",
            "dispatch_report_progress",
            "dispatch_ask_question",
            "dispatch_consult_agent",
            "dispatch_upload_artifact",
            "dispatch_report_pr",
        ] {
            assert!(
                !server.tool_router.has_route(forbidden),
                "room-scoped MCP server must not expose `{forbidden}`"
            );
        }
        assert!(
            server
                .get_info()
                .instructions
                .as_deref()
                .unwrap_or("")
                .contains("strictly restricted to the active multi-agent communication room")
        );
    }
}
