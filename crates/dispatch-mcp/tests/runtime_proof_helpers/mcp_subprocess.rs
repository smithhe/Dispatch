//! Subprocess JSON-RPC stdio test client driving the real compiled `dispatch-mcp` binary.

use std::io::{BufRead, BufReader, Read, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex as StdMutex};
use std::thread::JoinHandle;
use std::time::Duration;

use serde_json::{Value, json};

/// Drives the real compiled `dispatch-mcp` binary over stdin/stdout pipes while capturing stderr
/// separately to assert zero log pollution on stdout and zero secret leaks on stderr.
pub struct McpSubprocessClient {
    child: Option<Child>,
    stdin: Arc<StdMutex<Option<ChildStdin>>>,
    stdout: Arc<StdMutex<BufReader<ChildStdout>>>,
    stderr_buf: Arc<StdMutex<String>>,
    stderr_thread: Option<JoinHandle<()>>,
    next_id: u64,
}

impl McpSubprocessClient {
    pub fn spawn(server_url: &str, worker_token: &str, rust_log: &str) -> Self {
        let mut child = Command::new(env!("CARGO_BIN_EXE_dispatch-mcp"))
            .env_clear()
            .env("PATH", std::env::var("PATH").unwrap_or_default())
            .env("DISPATCH_SERVER_URL", server_url)
            .env("DISPATCH_WORKER_TOKEN", worker_token)
            .env("RUST_LOG", rust_log)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .expect("spawn compiled dispatch-mcp binary");

        let stdin = child.stdin.take().expect("piped stdin");
        let stdout = child.stdout.take().expect("piped stdout");
        let mut stderr = child.stderr.take().expect("piped stderr");

        let stderr_buf = Arc::new(StdMutex::new(String::new()));
        let stderr_buf_bg = Arc::clone(&stderr_buf);
        let stderr_thread = std::thread::spawn(move || {
            let mut raw = Vec::new();
            let _ = stderr.read_to_end(&mut raw);
            let text = String::from_utf8_lossy(&raw);
            stderr_buf_bg.lock().unwrap().push_str(&text);
        });

        Self {
            child: Some(child),
            stdin: Arc::new(StdMutex::new(Some(stdin))),
            stdout: Arc::new(StdMutex::new(BufReader::new(stdout))),
            stderr_buf,
            stderr_thread: Some(stderr_thread),
            next_id: 1,
        }
    }

    pub async fn send_frame(&self, payload: &Value) {
        let encoded = format!("{}\n", serde_json::to_string(payload).unwrap());
        let stdin = Arc::clone(&self.stdin);
        tokio::task::spawn_blocking(move || {
            let mut guard = stdin.lock().unwrap();
            let writer = guard.as_mut().expect("stdin still open");
            writer
                .write_all(encoded.as_bytes())
                .expect("write MCP frame");
            writer.flush().expect("flush MCP frame");
        })
        .await
        .expect("stdin writer task");
    }

    pub async fn read_frame(&self) -> Value {
        let stdout = Arc::clone(&self.stdout);
        let raw_line = tokio::time::timeout(
            Duration::from_secs(10),
            tokio::task::spawn_blocking(move || {
                let mut reader = stdout.lock().unwrap();
                let mut line = String::new();
                let n = reader.read_line(&mut line).expect("read stdout line");
                assert!(n > 0, "unexpected EOF on dispatch-mcp stdout");
                line
            }),
        )
        .await
        .expect("timed out waiting for dispatch-mcp stdout frame")
        .expect("stdout reader task");

        // Strictly verify clean JSON-RPC framing with zero tracing/log pollution on stdout.
        let parsed: Value = serde_json::from_str(&raw_line).unwrap_or_else(|err| {
            panic!("stdout line was not clean JSON-RPC ({err}): {raw_line:?}")
        });
        assert_eq!(
            parsed.get("jsonrpc").and_then(Value::as_str),
            Some("2.0"),
            "stdout frame missing jsonrpc=2.0: {parsed}"
        );
        parsed
    }

    pub async fn initialize(&mut self) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        self.send_frame(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": { "name": "runtime-proof-test", "version": "0.1.0" }
            }
        }))
        .await;
        let resp = self.read_frame().await;
        assert!(resp.get("error").is_none(), "initialize failed: {resp}");
        self.send_frame(&json!({
            "jsonrpc": "2.0",
            "method": "notifications/initialized"
        }))
        .await;
        resp
    }

    pub async fn list_tools(&mut self) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        self.send_frame(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "tools/list",
            "params": {}
        }))
        .await;
        self.read_frame().await
    }

    pub async fn call_tool(&mut self, name: &str, arguments: Value) -> Value {
        let id = self.next_id;
        self.next_id += 1;
        self.send_frame(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": "tools/call",
            "params": {
                "name": name,
                "arguments": arguments
            }
        }))
        .await;
        let resp = self.read_frame().await;
        assert!(
            resp.get("error").is_none(),
            "tool {name} returned JSON-RPC error: {resp}"
        );
        assert_ne!(
            resp["result"].get("isError").and_then(Value::as_bool),
            Some(true),
            "tool {name} returned isError=true: {resp}"
        );
        let text = resp["result"]["content"][0]["text"]
            .as_str()
            .expect("tool text content");
        serde_json::from_str(text).expect("valid JSON tool payload")
    }

    /// Closes stdin (EOF), waits cleanly for subprocess exit, and returns `(ExitStatus, stderr)`.
    pub async fn shutdown(mut self) -> (ExitStatus, String) {
        let _ = self.stdin.lock().unwrap().take();
        let mut child = self.child.take().expect("child present");
        let status = tokio::time::timeout(
            Duration::from_secs(10),
            tokio::task::spawn_blocking(move || child.wait().expect("wait for dispatch-mcp")),
        )
        .await
        .expect("dispatch-mcp did not exit cleanly on EOF")
        .expect("wait task");

        if let Some(handle) = self.stderr_thread.take() {
            let _ = handle.join();
        }
        let stderr = self.stderr_buf.lock().unwrap().clone();
        (status, stderr)
    }
}

impl Drop for McpSubprocessClient {
    fn drop(&mut self) {
        let _ = self.stdin.lock().unwrap().take();
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        if let Some(handle) = self.stderr_thread.take() {
            let _ = handle.join();
        }
    }
}
