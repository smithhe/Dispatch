#![deny(clippy::print_stdout)]

use anyhow::Context;
use dispatch_mcp::{DispatchMcpServer, McpConfig, serve_stdio};
use tracing_subscriber::EnvFilter;

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    // MCP stdio servers must reserve stdout strictly for JSON-RPC frames.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("warn,dispatch_mcp=info")),
        )
        .init();

    let config = McpConfig::from_env().context("failed to load dispatch-mcp configuration")?;
    let max_frame_bytes = config.max_frame_bytes();
    let server =
        DispatchMcpServer::from_config(&config).context("failed to initialize dispatch-mcp")?;

    serve_stdio(server, max_frame_bytes).await
}
