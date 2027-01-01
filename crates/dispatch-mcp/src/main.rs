#![deny(clippy::print_stdout)]

use std::io::Write as _;

use anyhow::Context;
use dispatch_mcp::{DispatchMcpServer, McpConfig, serve_stdio};
use tracing_subscriber::EnvFilter;

#[tokio::main(flavor = "current_thread")]
async fn main() -> anyhow::Result<()> {
    if std::env::args()
        .skip(1)
        .any(|arg| arg == "--print-capabilities")
    {
        let mut stdout = std::io::stdout().lock();
        stdout
            .write_all(b"{\"dynamic_token_file\":true}\n")
            .context("failed to write dispatch-mcp capabilities")?;
        stdout
            .flush()
            .context("failed to flush dispatch-mcp capabilities")?;
        return Ok(());
    }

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
