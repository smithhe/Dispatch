//! Permissions engine for ACP and Codex chat harnesses: fact extraction, workspace/path
//! confinement, Dispatch MCP verification, read-only & workspace-confined shell validation,
//! Cursor tool-call correlation, and `acp_policy` kernel decision helpers.

mod cursor_correlation;
mod decision;
mod dispatch_mcp;
mod facts;
mod paths;
mod read_only;
mod shell;
mod workspace_shell;

#[cfg(test)]
pub(crate) use shell::{is_safe_read_only_shell_argv, is_safe_read_only_shell_command};

#[allow(unused_imports)]
pub(super) use cursor_correlation::*;
#[allow(unused_imports)]
pub(super) use decision::*;
#[allow(unused_imports)]
pub(super) use dispatch_mcp::*;
#[allow(unused_imports)]
pub(super) use facts::*;
#[allow(unused_imports)]
pub(super) use paths::*;
#[allow(unused_imports)]
pub(super) use read_only::*;
#[allow(unused_imports)]
pub(super) use shell::*;
#[allow(unused_imports)]
pub(super) use workspace_shell::*;
