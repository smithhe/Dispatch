//! Minimal pure-Rust RFC 6455 loopback WebSocket mock server for `CodexAdapter` cross-crate
//! integration tests (zero extra crate dependencies and zero `unsafe` code).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex};

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

/// Shared controllable state for the local mock Codex `app-server` v2 WebSocket endpoint.
#[derive(Default)]
pub struct MockCodexState {
    pub expected_auth: Option<String>,
    pub initialize_count: AtomicUsize,
    pub initialized_notif_count: AtomicUsize,
    pub launch_count: AtomicUsize,
    pub turn_count: AtomicUsize,
    pub cancel_count: AtomicUsize,
    pub reattach_count: AtomicUsize,
    pub force_drop_next_status: AtomicBool,
    pub cancel_returns_unknown: AtomicBool,
    pub threads: StdMutex<HashMap<String, Value>>,
    pub last_launch_params: StdMutex<Option<Value>>,
}

/// Spawns a local loopback RFC 6455 WebSocket server speaking the Codex `app-server` v2 JSON-RPC
/// wire protocol (`initialize`, `initialized`, `thread/start`, `turn/start`, `thread/read`,
/// `thread/resume`, `turn/interrupt`).
pub async fn spawn_mock_codex_ws(
    state: Arc<MockCodexState>,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind loopback ws listener");
    let addr = listener.local_addr().expect("local ws addr");

    let handle = tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let state = Arc::clone(&state);
            tokio::spawn(async move {
                let _ = handle_ws_connection(stream, state).await;
            });
        }
    });

    (format!("ws://{addr}"), handle)
}

async fn handle_ws_connection(
    stream: TcpStream,
    state: Arc<MockCodexState>,
) -> std::io::Result<()> {
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = BufReader::new(read_half);

    // 1. Parse HTTP/1.1 WebSocket upgrade headers.
    let mut request_line = String::new();
    if reader.read_line(&mut request_line).await? == 0 {
        return Ok(());
    }
    let mut ws_key: Option<String> = None;
    let mut auth_header: Option<String> = None;
    loop {
        let mut line = String::new();
        let n = reader.read_line(&mut line).await?;
        if n == 0 || line == "\r\n" || line == "\n" {
            break;
        }
        if let Some((name, val)) = line.split_once(':') {
            let trimmed_name = name.trim();
            let trimmed_val = val.trim();
            if trimmed_name.eq_ignore_ascii_case("sec-websocket-key") {
                ws_key = Some(trimmed_val.to_string());
            } else if trimmed_name.eq_ignore_ascii_case("authorization") {
                auth_header = Some(trimmed_val.to_string());
            }
        }
    }

    if let Some(ref expected) = state.expected_auth
        && auth_header.as_deref() != Some(expected.as_str())
    {
        write_half
            .write_all(
                b"HTTP/1.1 401 Unauthorized\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await?;
        return Ok(());
    }

    let Some(key) = ws_key else {
        write_half
            .write_all(
                b"HTTP/1.1 400 Bad Request\r\nContent-Length: 0\r\nConnection: close\r\n\r\n",
            )
            .await?;
        return Ok(());
    };

    let accept = compute_websocket_accept(&key);
    let handshake = format!(
        "HTTP/1.1 101 Switching Protocols\r\n\
         Upgrade: websocket\r\n\
         Connection: Upgrade\r\n\
         Sec-WebSocket-Accept: {accept}\r\n\r\n"
    );
    write_half.write_all(handshake.as_bytes()).await?;
    write_half.flush().await?;

    // 2. Serve RFC 6455 JSON-RPC frames enforcing the v2 `initialize` -> `initialized` handshake.
    let mut handshaken = false;
    while let Some((opcode, payload)) = read_ws_frame(&mut reader).await? {
        match opcode {
            0x1 => {
                let text = String::from_utf8_lossy(&payload);
                let Ok(req) = serde_json::from_str::<Value>(&text) else {
                    continue;
                };
                let method = req.get("method").and_then(Value::as_str).unwrap_or("");
                let Some(id) = req.get("id").and_then(Value::as_u64) else {
                    if method == "initialized" {
                        state.initialized_notif_count.fetch_add(1, Ordering::SeqCst);
                        handshaken = true;
                    }
                    continue;
                };
                let params = &req["params"];

                let Some(resp) = dispatch_codex_rpc(&state, id, method, params, handshaken) else {
                    // Simulated transport drop (close without responding).
                    let _ = write_ws_frame(&mut write_half, 0x8, &[]).await;
                    let _ = write_half.shutdown().await;
                    break;
                };
                write_ws_frame(&mut write_half, 0x1, resp.to_string().as_bytes()).await?;
            }
            0x8 => {
                let _ = write_ws_frame(&mut write_half, 0x8, &[]).await;
                break;
            }
            0x9 => {
                write_ws_frame(&mut write_half, 0xA, &payload).await?;
            }
            _ => {}
        }
    }

    Ok(())
}

fn dispatch_codex_rpc(
    state: &MockCodexState,
    id: u64,
    method: &str,
    params: &Value,
    handshaken: bool,
) -> Option<Value> {
    if method == "initialize" {
        state.initialize_count.fetch_add(1, Ordering::SeqCst);
        return Some(json!({
            "jsonrpc": "2.0",
            "id": id,
            "result": {
                "userAgent": "codex-app-server-mock/0.177.3",
                "codexHome": "/tmp/codex-mock",
            }
        }));
    }
    if !handshaken {
        return Some(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32002, "message": "not initialized" }
        }));
    }

    match method {
        "thread/start" => {
            *state.last_launch_params.lock().unwrap() = Some(params.clone());
            let n = state.launch_count.fetch_add(1, Ordering::SeqCst) + 1;
            let sid = format!("codex-thread-{n}");
            let thread_obj = json!({
                "id": sid,
                "status": { "type": "idle" },
                "turns": []
            });
            state
                .threads
                .lock()
                .unwrap()
                .insert(sid, thread_obj.clone());
            Some(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "thread": thread_obj,
                }
            }))
        }
        "turn/start" => {
            let tid = params["threadId"].as_str().unwrap_or("");
            let tn = state.turn_count.fetch_add(1, Ordering::SeqCst) + 1;
            let turn_id = format!("turn-{tn}");
            let turn_obj = json!({
                "id": turn_id,
                "status": "inProgress",
                "items": []
            });
            let mut threads = state.threads.lock().unwrap();
            if let Some(thread) = threads.get_mut(tid) {
                thread["status"] = json!({ "type": "active", "activeFlags": [] });
                if let Some(arr) = thread["turns"].as_array_mut() {
                    arr.push(turn_obj.clone());
                }
            }
            Some(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "turn": turn_obj,
                }
            }))
        }
        "thread/read" => {
            if state.force_drop_next_status.swap(false, Ordering::SeqCst) {
                return None;
            }
            let tid = params["threadId"].as_str().unwrap_or("");
            let thread_obj = state
                .threads
                .lock()
                .unwrap()
                .get(tid)
                .cloned()
                .unwrap_or_else(|| {
                    json!({
                        "id": tid,
                        "status": { "type": "notLoaded" },
                        "turns": []
                    })
                });
            Some(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "thread": thread_obj,
                }
            }))
        }
        "thread/resume" => {
            state.reattach_count.fetch_add(1, Ordering::SeqCst);
            let tid = params["threadId"].as_str().unwrap_or("");
            let thread_obj = state
                .threads
                .lock()
                .unwrap()
                .get(tid)
                .cloned()
                .unwrap_or_else(|| {
                    json!({
                        "id": tid,
                        "status": { "type": "active", "activeFlags": [] },
                        "turns": []
                    })
                });
            Some(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {
                    "thread": thread_obj,
                }
            }))
        }
        "turn/interrupt" => {
            state.cancel_count.fetch_add(1, Ordering::SeqCst);
            let tid = params["threadId"].as_str().unwrap_or("");
            let turn_id = params["turnId"].as_str().unwrap_or("");
            if !state.cancel_returns_unknown.load(Ordering::SeqCst) {
                let mut threads = state.threads.lock().unwrap();
                if let Some(thread) = threads.get_mut(tid) {
                    thread["status"] = json!({ "type": "idle" });
                    if let Some(arr) = thread["turns"].as_array_mut() {
                        for turn in arr.iter_mut() {
                            if turn["id"].as_str() == Some(turn_id)
                                || turn["status"].as_str() == Some("inProgress")
                            {
                                turn["status"] = Value::String("interrupted".to_string());
                            }
                        }
                    }
                }
            }
            Some(json!({
                "jsonrpc": "2.0",
                "id": id,
                "result": {}
            }))
        }
        _ => Some(json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": -32601, "message": format!("method not found: {method}") }
        })),
    }
}

async fn read_ws_frame<R: AsyncReadExt + Unpin>(
    reader: &mut R,
) -> std::io::Result<Option<(u8, Vec<u8>)>> {
    let mut header = [0u8; 2];
    match reader.read_exact(&mut header).await {
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(err) => return Err(err),
    }

    let opcode = header[0] & 0x0F;
    let masked = (header[1] & 0x80) != 0;
    let len_code = header[1] & 0x7F;
    let payload_len: usize = match len_code {
        0..=125 => usize::from(len_code),
        126 => {
            let mut ext = [0u8; 2];
            reader.read_exact(&mut ext).await?;
            usize::from(u16::from_be_bytes(ext))
        }
        127 => {
            let mut ext = [0u8; 8];
            reader.read_exact(&mut ext).await?;
            usize::try_from(u64::from_be_bytes(ext)).map_err(|_| {
                std::io::Error::new(std::io::ErrorKind::InvalidData, "ws frame too large")
            })?
        }
        _ => unreachable!(),
    };

    let mask_key = if masked {
        let mut mask = [0u8; 4];
        reader.read_exact(&mut mask).await?;
        Some(mask)
    } else {
        None
    };

    let mut payload = vec![0u8; payload_len];
    reader.read_exact(&mut payload).await?;
    if let Some(mask) = mask_key {
        for (idx, byte) in payload.iter_mut().enumerate() {
            *byte ^= mask[idx % 4];
        }
    }
    Ok(Some((opcode, payload)))
}

async fn write_ws_frame<W: AsyncWriteExt + Unpin>(
    writer: &mut W,
    opcode: u8,
    payload: &[u8],
) -> std::io::Result<()> {
    let mut frame = Vec::with_capacity(payload.len() + 10);
    frame.push(0x80 | (opcode & 0x0F));
    let len = payload.len();
    if len <= 125 {
        frame.push(len as u8);
    } else if len <= usize::from(u16::MAX) {
        frame.push(126);
        frame.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        frame.push(127);
        frame.extend_from_slice(&(len as u64).to_be_bytes());
    }
    frame.extend_from_slice(payload);
    writer.write_all(&frame).await?;
    writer.flush().await
}

fn compute_websocket_accept(client_key: &str) -> String {
    const WS_GUID: &str = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
    let mut input = Vec::with_capacity(client_key.len() + WS_GUID.len());
    input.extend_from_slice(client_key.as_bytes());
    input.extend_from_slice(WS_GUID.as_bytes());
    let digest = sha1_digest(&input);
    base64_encode(&digest)
}

/// Pure-Rust SHA-1 implementation strictly for RFC 6455 `Sec-WebSocket-Accept` handshake in tests.
fn sha1_digest(data: &[u8]) -> [u8; 20] {
    let mut h0: u32 = 0x6745_2301;
    let mut h1: u32 = 0xEFCD_AB89;
    let mut h2: u32 = 0x98BA_DCFE;
    let mut h3: u32 = 0x1032_5476;
    let mut h4: u32 = 0xC3D2_E1F0;

    let bit_len = (data.len() as u64).wrapping_mul(8);
    let mut msg = data.to_vec();
    msg.push(0x80);
    while (msg.len() % 64) != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_be_bytes());

    for chunk in msg.as_chunks::<64>().0 {
        let mut w = [0u32; 80];
        for i in 0..16 {
            w[i] = u32::from_be_bytes([
                chunk[i * 4],
                chunk[i * 4 + 1],
                chunk[i * 4 + 2],
                chunk[i * 4 + 3],
            ]);
        }
        for i in 16..80 {
            w[i] = (w[i - 3] ^ w[i - 8] ^ w[i - 14] ^ w[i - 16]).rotate_left(1);
        }

        let (mut a, mut b, mut c, mut d, mut e) = (h0, h1, h2, h3, h4);
        for (i, &word) in w.iter().enumerate() {
            let (f, k) = match i {
                0..=19 => ((b & c) | ((!b) & d), 0x5A82_7999),
                20..=39 => (b ^ c ^ d, 0x6ED9_EBA1),
                40..=59 => ((b & c) | (b & d) | (c & d), 0x8F1B_BCDC),
                _ => (b ^ c ^ d, 0xCA62_C1D6),
            };
            let temp = a
                .rotate_left(5)
                .wrapping_add(f)
                .wrapping_add(e)
                .wrapping_add(k)
                .wrapping_add(word);
            e = d;
            d = c;
            c = b.rotate_left(30);
            b = a;
            a = temp;
        }
        h0 = h0.wrapping_add(a);
        h1 = h1.wrapping_add(b);
        h2 = h2.wrapping_add(c);
        h3 = h3.wrapping_add(d);
        h4 = h4.wrapping_add(e);
    }

    let mut out = [0u8; 20];
    for (idx, word) in [h0, h1, h2, h3, h4].into_iter().enumerate() {
        out[idx * 4..idx * 4 + 4].copy_from_slice(&word.to_be_bytes());
    }
    out
}

fn base64_encode(input: &[u8]) -> String {
    const TABLE: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(input.len().div_ceil(3) * 4);
    for chunk in input.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = if chunk.len() > 1 {
            u32::from(chunk[1])
        } else {
            0
        };
        let b2 = if chunk.len() > 2 {
            u32::from(chunk[2])
        } else {
            0
        };
        let triple = (b0 << 16) | (b1 << 8) | b2;
        out.push(TABLE[((triple >> 18) & 0x3F) as usize] as char);
        out.push(TABLE[((triple >> 12) & 0x3F) as usize] as char);
        out.push(if chunk.len() > 1 {
            TABLE[((triple >> 6) & 0x3F) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            TABLE[(triple & 0x3F) as usize] as char
        } else {
            '='
        });
    }
    out
}
