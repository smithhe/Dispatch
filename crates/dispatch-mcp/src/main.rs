use anyhow::Context;
use dispatch_mcp::McpServer;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    // MCP stdio servers must reserve stdout strictly for JSON-RPC frames.
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new("warn,dispatch_mcp=info")),
        )
        .init();

    let server = McpServer::from_env();
    let stdin = tokio::io::stdin();
    let mut stdout = tokio::io::stdout();
    let mut lines = BufReader::new(stdin).lines();

    while let Some(line) = lines.next_line().await.context("failed to read stdin")? {
        if let Some(response) = server.handle_line(&line) {
            let encoded = serde_json::to_string(&response)
                .context("failed to serialize JSON-RPC response")?;
            stdout
                .write_all(encoded.as_bytes())
                .await
                .context("failed to write response")?;
            stdout
                .write_all(b"\n")
                .await
                .context("failed to write newline")?;
            stdout.flush().await.context("failed to flush stdout")?;
        }
    }

    Ok(())
}
