//! Shared shell worker for ACP transport tests.

use dispatch_core::{AgentId, ExecutionId, TicketId};

use super::super::types::ProcessLaunchSpec;

#[cfg(unix)]
pub(super) fn test_acp_launch_spec(exec_id: &str, post_prompt_shell: &str) -> ProcessLaunchSpec {
    let script = format!(
        "IFS= read -r _init; \
         printf '{{\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{{\"protocolVersion\":1}}}}\\n'; \
         IFS= read -r _new; \
         printf '{{\"jsonrpc\":\"2.0\",\"id\":2,\"result\":{{\"sessionId\":\"acp-sess-1\"}}}}\\n'; \
         IFS= read -r _prompt; \
         {post_prompt_shell}"
    );
    ProcessLaunchSpec {
        binary: "/bin/sh".to_string(),
        args: vec!["-c".to_string(), script],
        working_directory: None,
        env: Vec::new(),
        execution_id: ExecutionId::new(exec_id).unwrap(),
        ticket_id: TicketId::new("ticket-acp-unit").unwrap(),
        agent_id: AgentId::new("agent-acp-unit").unwrap(),
        idempotency_key: format!("idem-{exec_id}"),
        prompt: "run unit test".to_string(),
    }
}
