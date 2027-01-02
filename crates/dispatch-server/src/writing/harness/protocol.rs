//! ACP v1 JSON-RPC stdio framing, bounded stdout reading, and fail-closed RPC dispatch.

use std::io::{BufRead as _, BufReader};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{self, Receiver};
use std::sync::{Arc, Mutex as StdMutex};
use std::time::{Duration, Instant};

use serde_json::{Value, json};

use super::process::{AcpSubprocess, IO_POLL_SLICE, read_redacted_stderr_snippet};
use super::types::{WritingHarnessError, redact_error_message};

pub(super) const ACP_INIT_RPC_ID: u64 = 1;
pub(super) const ACP_SESSION_NEW_RPC_ID: u64 = 2;
pub(super) const ACP_SESSION_PROMPT_RPC_ID: u64 = 3;

const MAX_ACP_LINE_BYTES: usize = 2 * 1024 * 1024;
const MAX_ACCUMULATED_OUTPUT_BYTES: usize = 512 * 1024;
const STDOUT_EVENT_QUEUE_CAPACITY: usize = 64;
const MAX_STDOUT_EVENTS: usize = 4096;
const MAX_TOTAL_STDOUT_BYTES: usize = 4 * 1024 * 1024;
const EXIT_STDOUT_DRAIN_GRACE: Duration = Duration::from_millis(100);

pub(super) enum StdoutEvent {
    Message(Value),
    Overflow,
    Closed,
}

#[allow(clippy::too_many_arguments)]
pub(super) fn wait_for_rpc_response(
    rx: &Receiver<StdoutEvent>,
    proc: &mut AcpSubprocess,
    expected_id: u64,
    operation: &'static str,
    deadline: Instant,
    started: Instant,
    abort_flag: &AtomicBool,
    stderr_tail: &Arc<StdMutex<Vec<u8>>>,
    mut text_sink: Option<&mut String>,
) -> Result<Value, WritingHarnessError> {
    let mut exit_drain_deadline: Option<Instant> = None;

    loop {
        if abort_flag.load(Ordering::SeqCst) {
            return Err(WritingHarnessError::Cancelled);
        }
        let now = Instant::now();
        if now >= deadline {
            return Err(WritingHarnessError::Timeout {
                elapsed: started.elapsed(),
            });
        }
        let effective_deadline = exit_drain_deadline.map_or(deadline, |d| d.min(deadline));
        let wait_slice = effective_deadline
            .saturating_duration_since(now)
            .min(IO_POLL_SLICE);

        match rx.recv_timeout(wait_slice) {
            Ok(StdoutEvent::Message(msg)) => {
                if let Some(res) = handle_stdout_message(
                    &msg,
                    proc,
                    expected_id,
                    operation,
                    text_sink.as_deref_mut(),
                )? {
                    return Ok(res);
                }
            }
            Ok(StdoutEvent::Overflow) => {
                return Err(WritingHarnessError::Protocol {
                    message: format!("ACP stdout exceeded safety budget during `{operation}`"),
                });
            }
            Ok(StdoutEvent::Closed) | Err(mpsc::RecvTimeoutError::Disconnected) => {
                let exit_detail = match proc.child.try_wait() {
                    Ok(Some(status)) => format!(" (exited with {status})"),
                    _ => String::new(),
                };
                let stderr_snippet = read_redacted_stderr_snippet(stderr_tail);
                let suffix = if stderr_snippet.is_empty() {
                    String::new()
                } else {
                    format!(": {stderr_snippet}")
                };
                return Err(WritingHarnessError::Transport {
                    message: redact_error_message(&format!(
                        "ACP stdout closed before `{operation}` completed{exit_detail}{suffix}"
                    )),
                    retryable: true,
                });
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                if let Ok(Some(status)) = proc.child.try_wait() {
                    // Drain any already-buffered stdout events before concluding the child exited
                    // without completing so fast-exiting wrappers never lose an `end_turn` reply.
                    while let Ok(ev) = rx.try_recv() {
                        match ev {
                            StdoutEvent::Message(msg) => {
                                if let Some(res) = handle_stdout_message(
                                    &msg,
                                    proc,
                                    expected_id,
                                    operation,
                                    text_sink.as_deref_mut(),
                                )? {
                                    return Ok(res);
                                }
                            }
                            StdoutEvent::Overflow => {
                                return Err(WritingHarnessError::Protocol {
                                    message: format!(
                                        "ACP stdout exceeded safety budget during `{operation}`"
                                    ),
                                });
                            }
                            StdoutEvent::Closed => {
                                exit_drain_deadline = Some(Instant::now());
                                break;
                            }
                        }
                    }

                    let drain_limit = *exit_drain_deadline.get_or_insert_with(|| {
                        Instant::now()
                            .checked_add(EXIT_STDOUT_DRAIN_GRACE)
                            .unwrap_or(deadline)
                            .min(deadline)
                    });
                    if Instant::now() >= drain_limit {
                        let stderr_snippet = read_redacted_stderr_snippet(stderr_tail);
                        let suffix = if stderr_snippet.is_empty() {
                            String::new()
                        } else {
                            format!(": {stderr_snippet}")
                        };
                        return Err(WritingHarnessError::Transport {
                            message: redact_error_message(&format!(
                                "ACP process exited with {status} before `{operation}` completed{suffix}"
                            )),
                            retryable: true,
                        });
                    }
                }
            }
        }
    }
}

fn handle_stdout_message(
    msg: &Value,
    proc: &AcpSubprocess,
    expected_id: u64,
    operation: &'static str,
    text_sink: Option<&mut String>,
) -> Result<Option<Value>, WritingHarnessError> {
    // Handle agent-initiated JSON-RPC requests fail-closed so the subprocess never hangs.
    if let (Some(req_method), Some(req_id)) = (
        msg.get("method").and_then(Value::as_str),
        msg.get("id").filter(|v| !v.is_null()),
    ) {
        let reply = build_fail_closed_agent_reply(req_id, req_method, msg.get("params"));
        proc.send_json(&reply)?;
        return Ok(None);
    }

    // Collect streamed assistant prose chunks from `session/update`.
    if msg.get("method").and_then(Value::as_str) == Some("session/update") {
        if let Some(sink) = text_sink
            && let Some(chunk) = extract_agent_message_chunk(msg)
        {
            if sink.len().saturating_add(chunk.len()) > MAX_ACCUMULATED_OUTPUT_BYTES {
                return Err(WritingHarnessError::Protocol {
                    message: format!(
                        "ACP streamed output exceeded maximum {} bytes",
                        MAX_ACCUMULATED_OUTPUT_BYTES
                    ),
                });
            }
            sink.push_str(&chunk);
        }
        return Ok(None);
    }

    // Match JSON-RPC response by ID.
    if msg.get("method").is_none() && msg.get("id").and_then(Value::as_u64) == Some(expected_id) {
        if let Some(err_val) = msg.get("error").filter(|v| !v.is_null()) {
            let raw = err_val
                .get("message")
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| err_val.to_string());
            return Err(WritingHarnessError::Protocol {
                message: redact_error_message(&format!("ACP `{operation}` error: {raw}")),
            });
        }
        if let Some(result) = msg.get("result") {
            return Ok(Some(result.clone()));
        }
        return Err(WritingHarnessError::Protocol {
            message: format!("ACP `{operation}` response missing `result`"),
        });
    }

    Ok(None)
}

fn build_fail_closed_agent_reply(req_id: &Value, method: &str, params: Option<&Value>) -> Value {
    if method == "session/request_permission" {
        let reject_option = params
            .and_then(|p| p.get("options"))
            .and_then(Value::as_array)
            .and_then(|opts| {
                opts.iter().find_map(|opt| {
                    let kind = opt.get("kind").and_then(Value::as_str)?;
                    if kind == "reject_once" || kind == "reject_always" {
                        opt.get("optionId").and_then(Value::as_str)
                    } else {
                        None
                    }
                })
            });
        let outcome = match reject_option {
            Some(option_id) => json!({ "outcome": "selected", "optionId": option_id }),
            None => json!({ "outcome": "cancelled" }),
        };
        return json!({
            "jsonrpc": "2.0",
            "id": req_id,
            "result": { "outcome": outcome },
        });
    }

    json!({
        "jsonrpc": "2.0",
        "id": req_id,
        "error": {
            "code": -32601,
            "message": format!("method not supported by dispatch writing harness: {method}"),
        }
    })
}

fn extract_agent_message_chunk(msg: &Value) -> Option<String> {
    let update = msg.pointer("/params/update")?;
    let kind = update.get("sessionUpdate").and_then(Value::as_str)?;
    if kind != "agent_message_chunk" {
        return None;
    }

    if let Some(content) = update.get("content") {
        if let Some(text) = content.get("text").and_then(Value::as_str) {
            return Some(text.to_string());
        }
        if let Some(items) = content.as_array() {
            let mut out = String::new();
            for item in items {
                if let Some(t) = item.get("text").and_then(Value::as_str) {
                    out.push_str(t);
                }
            }
            if !out.is_empty() {
                return Some(out);
            }
        }
        if let Some(text) = content.as_str() {
            return Some(text.to_string());
        }
    }

    update
        .get("text")
        .and_then(Value::as_str)
        .map(str::to_string)
}

pub(super) fn extract_direct_result_text(result: &Value) -> Option<String> {
    result
        .get("text")
        .or_else(|| result.get("output"))
        .and_then(Value::as_str)
        .map(str::to_string)
}

/// Returns `true` when an incoming JSON-RPC frame is relevant to our single-shot ACP protocol
/// (RPC responses, agent-initiated requests, or `agent_message_chunk` updates). Ignored
/// notifications such as `agent_thought_chunk` are filtered out before queuing so a flooding
/// subprocess cannot saturate the bounded stdout channel.
fn is_relevant_acp_frame(parsed: &Value) -> bool {
    // JSON-RPC responses (no method, has id) or agent-initiated requests (has method and non-null id).
    if parsed.get("id").is_some_and(|v| !v.is_null()) {
        return true;
    }
    if parsed.get("method").and_then(Value::as_str) == Some("session/update") {
        return parsed
            .pointer("/params/update/sessionUpdate")
            .and_then(Value::as_str)
            == Some("agent_message_chunk");
    }
    false
}

pub(super) fn spawn_stdout_reader_thread(
    stdout: std::process::ChildStdout,
) -> Receiver<StdoutEvent> {
    let (tx, rx) = mpsc::sync_channel::<StdoutEvent>(STDOUT_EVENT_QUEUE_CAPACITY);
    let _ = std::thread::Builder::new()
        .name("dispatch-writing-acp-stdout".to_string())
        .spawn(move || {
            let mut reader = BufReader::with_capacity(4096, stdout);
            let mut line_buf = Vec::with_capacity(1024);
            let mut discarding_oversized = false;
            let mut total_bytes_read = 0usize;
            let mut total_events_seen = 0usize;

            loop {
                let available = match reader.fill_buf() {
                    Ok([]) | Err(_) => break,
                    Ok(chunk) => chunk,
                };

                let nl_pos = available.iter().position(|&b| b == b'\n');
                let consumed = nl_pos.map_or(available.len(), |pos| pos + 1);
                total_bytes_read = total_bytes_read.saturating_add(consumed);
                if total_bytes_read > MAX_TOTAL_STDOUT_BYTES {
                    let _ = tx.send(StdoutEvent::Overflow);
                    return;
                }

                if let Some(nl_pos) = nl_pos {
                    let segment = &available[..nl_pos];
                    if !discarding_oversized
                        && line_buf.len().saturating_add(segment.len()) <= MAX_ACP_LINE_BYTES
                    {
                        line_buf.extend_from_slice(segment);
                        if let Ok(line) = std::str::from_utf8(&line_buf)
                            && let Ok(parsed) = serde_json::from_str::<Value>(line.trim())
                            && is_relevant_acp_frame(&parsed)
                        {
                            total_events_seen += 1;
                            if total_events_seen > MAX_STDOUT_EVENTS {
                                let _ = tx.send(StdoutEvent::Overflow);
                                return;
                            }
                            if tx.send(StdoutEvent::Message(parsed)).is_err() {
                                return;
                            }
                        }
                    }
                    line_buf.clear();
                    discarding_oversized = false;
                } else if !discarding_oversized {
                    if line_buf.len().saturating_add(available.len()) <= MAX_ACP_LINE_BYTES {
                        line_buf.extend_from_slice(available);
                    } else {
                        line_buf.clear();
                        discarding_oversized = true;
                    }
                }
                reader.consume(consumed);
            }

            let _ = tx.send(StdoutEvent::Closed);
        });
    rx
}
