//! Subprocess JSON-RPC stdio test client driving the real compiled `dispatch-mcp` binary.

use std::io::{BufRead, BufReader, Read, Write};
use std::process::{Child, ChildStdin, ChildStdout, Command, ExitStatus, Stdio};
use std::sync::{Arc, Mutex as StdMutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use serde_json::{Value, json};

/// Drives the real compiled `dispatch-mcp` binary over stdin/stdout pipes while capturing stderr
/// separately to assert zero log pollution on stdout and zero secret leaks on stderr.
pub struct McpSubprocessClient {
    child: Arc<StdMutex<Option<Child>>>,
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
            stderr_buf_bg
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .push_str(&text);
        });

        Self {
            child: Arc::new(StdMutex::new(Some(child))),
            stdin: Arc::new(StdMutex::new(Some(stdin))),
            stdout: Arc::new(StdMutex::new(BufReader::new(stdout))),
            stderr_buf,
            stderr_thread: Some(stderr_thread),
            next_id: 1,
        }
    }

    fn kill_and_reap_sync(child_slot: &StdMutex<Option<Child>>) {
        if let Some(mut child) = child_slot.lock().unwrap_or_else(|e| e.into_inner()).take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }

    pub async fn send_frame(&self, payload: &Value) {
        let encoded = format!("{}\n", serde_json::to_string(payload).unwrap());
        let stdin = Arc::clone(&self.stdin);
        tokio::task::spawn_blocking(move || {
            let mut guard = stdin.lock().unwrap_or_else(|e| e.into_inner());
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
        let wait_res = tokio::time::timeout(
            Duration::from_secs(10),
            tokio::task::spawn_blocking(move || {
                let mut reader = stdout.lock().unwrap_or_else(|e| e.into_inner());
                let mut line = String::new();
                let n = reader.read_line(&mut line).expect("read stdout line");
                assert!(n > 0, "unexpected EOF on dispatch-mcp stdout");
                line
            }),
        )
        .await;

        let raw_line = match wait_res {
            Ok(joined) => joined.expect("stdout reader task"),
            Err(_) => {
                // Kill and reap child before panicking so Drop's stderr_thread join never hangs.
                Self::kill_and_reap_sync(&self.child);
                panic!("timed out waiting for dispatch-mcp stdout frame");
            }
        };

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
        assert_eq!(
            resp.get("id").and_then(Value::as_u64),
            Some(id),
            "initialize response id mismatch: {resp}"
        );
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
        let resp = self.read_frame().await;
        assert_eq!(
            resp.get("id").and_then(Value::as_u64),
            Some(id),
            "tools/list response id mismatch: {resp}"
        );
        resp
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
        assert_eq!(
            resp.get("id").and_then(Value::as_u64),
            Some(id),
            "tool {name} response id mismatch: {resp}"
        );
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

    /// Closes stdin (EOF), polls `try_wait` against a bounded deadline (killing and reaping on
    /// timeout so `stderr_thread.join()` never deadlocks), and returns `(ExitStatus, stderr)`.
    pub async fn shutdown(mut self) -> (ExitStatus, String) {
        let _ = self.stdin.lock().unwrap_or_else(|e| e.into_inner()).take();
        let child_slot = Arc::clone(&self.child);
        let deadline = Instant::now() + Duration::from_secs(10);

        let wait_result = tokio::task::spawn_blocking(move || -> Result<ExitStatus, String> {
            let mut child = child_slot
                .lock()
                .unwrap_or_else(|e| e.into_inner())
                .take()
                .ok_or_else(|| "child already reaped".to_string())?;
            loop {
                match child.try_wait() {
                    Ok(Some(status)) => return Ok(status),
                    Ok(None) => {
                        if Instant::now() >= deadline {
                            let _ = child.kill();
                            let _ = child.wait();
                            return Err("dispatch-mcp did not exit cleanly on EOF before timeout"
                                .to_string());
                        }
                        std::thread::sleep(Duration::from_millis(20));
                    }
                    Err(err) => {
                        let _ = child.kill();
                        let _ = child.wait();
                        return Err(format!("try_wait failed: {err}"));
                    }
                }
            }
        })
        .await
        .expect("wait task panicked");

        if let Some(handle) = self.stderr_thread.take() {
            let _ = handle.join();
        }
        let stderr = self
            .stderr_buf
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        let status = wait_result.unwrap_or_else(|msg| panic!("{msg}; stderr={stderr}"));

        // Drain any remaining bytes from stdout to EOF after process exit to guarantee zero
        // trailing non-protocol / log pollution on stdout during shutdown.
        let stdout = Arc::clone(&self.stdout);
        let trailing = tokio::task::spawn_blocking(move || -> String {
            let mut reader = stdout.lock().unwrap_or_else(|e| e.into_inner());
            let mut rest = Vec::new();
            let _ = reader.read_to_end(&mut rest);
            String::from_utf8_lossy(&rest).into_owned()
        })
        .await
        .expect("stdout drain task panicked");
        assert!(
            trailing.is_empty(),
            "dispatch-mcp wrote unexpected trailing stdout bytes on shutdown: {trailing:?}; stderr={stderr}"
        );

        (status, stderr)
    }
}

impl Drop for McpSubprocessClient {
    fn drop(&mut self) {
        let _ = self.stdin.lock().unwrap_or_else(|e| e.into_inner()).take();
        Self::kill_and_reap_sync(&self.child);
        if let Some(handle) = self.stderr_thread.take() {
            let _ = handle.join();
        }
    }
}
