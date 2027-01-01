//! Fast self-tests for `dispatch-e2e-server`: verifies startup, real OIDC PKCE login + subject
//! rejection, gated streaming, live mid-turn approval, hold + steer, hold + stop, compaction
//! modes, inline worker question + comms reply directives, private control-plane isolation, and
//! clean reset.

use std::collections::HashMap;
use std::io::{BufRead as _, BufReader};
use std::process::{Command, Stdio};
use std::time::Duration;

use dispatch_e2e_server::{E2eReadinessInfo, E2eServerConfig, start_e2e_server};
use dispatch_server::auth::{CSRF_COOKIE_NAME, CSRF_HEADER_NAME, SESSION_COOKIE_NAME};
use http::{HeaderMap, StatusCode, header};
use serde_json::{Value, json};

#[derive(Default)]
struct CookieJar {
    cookies: HashMap<String, String>,
}

impl CookieJar {
    fn ingest(&mut self, headers: &HeaderMap) {
        for val in headers.get_all(header::SET_COOKIE) {
            let Ok(raw) = val.to_str() else {
                continue;
            };
            let Some(first_part) = raw.split(';').next() else {
                continue;
            };
            let Some((name, value)) = first_part.split_once('=') else {
                continue;
            };
            let name = name.trim().to_string();
            let value = value.trim().to_string();
            if value.is_empty() || raw.to_ascii_lowercase().contains("max-age=0") {
                self.cookies.remove(&name);
            } else {
                self.cookies.insert(name, value);
            }
        }
    }

    fn header_value(&self) -> String {
        self.cookies
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join("; ")
    }

    fn get(&self, name: &str) -> Option<&str> {
        self.cookies.get(name).map(String::as_str)
    }
}

fn no_redirect_client() -> reqwest::Client {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(15))
        .build()
        .expect("build reqwest client")
}

/// Runs the real browser OIDC + PKCE login redirect chain against `app_url` and `idp_url`.
async fn perform_oidc_login(
    client: &reqwest::Client,
    app_url: &str,
) -> (StatusCode, CookieJar, Option<String>) {
    let mut jar = CookieJar::default();

    // Step 1: GET /api/v1/auth/login -> 302 to IdP /authorize + Set-Cookie dispatch_oidc_tx
    let login_resp = client
        .get(format!("{app_url}/api/v1/auth/login"))
        .send()
        .await
        .expect("GET /api/v1/auth/login");
    assert_eq!(login_resp.status(), StatusCode::FOUND);
    jar.ingest(login_resp.headers());
    let auth_url = login_resp
        .headers()
        .get(header::LOCATION)
        .expect("authorize location")
        .to_str()
        .expect("utf8 location")
        .to_string();

    // Step 2: GET {idp}/authorize?... -> 302 to /api/v1/auth/callback?code=...&state=...
    let idp_resp = client
        .get(&auth_url)
        .send()
        .await
        .expect("GET /authorize on loopback IdP");
    assert_eq!(idp_resp.status(), StatusCode::FOUND);
    let callback_url = idp_resp
        .headers()
        .get(header::LOCATION)
        .expect("callback location")
        .to_str()
        .expect("utf8 callback location")
        .to_string();

    // Step 3: GET /api/v1/auth/callback?code=...&state=... with dispatch_oidc_tx cookie
    let cb_resp = client
        .get(&callback_url)
        .header(header::COOKIE, jar.header_value())
        .send()
        .await
        .expect("GET /api/v1/auth/callback");
    let status = cb_resp.status();
    jar.ingest(cb_resp.headers());
    let post_login_loc = cb_resp
        .headers()
        .get(header::LOCATION)
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);

    (status, jar, post_login_loc)
}

async fn poll_turn_terminal(
    client: &reqwest::Client,
    app_url: &str,
    jar: &CookieJar,
    session_id: &str,
    turn_id: &str,
) -> Value {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let resp = client
            .get(format!("{app_url}/api/v1/chat/sessions/{session_id}/turns"))
            .header(header::COOKIE, jar.header_value())
            .send()
            .await
            .expect("list turns");
        assert_eq!(resp.status(), StatusCode::OK);
        let body: Value = resp.json().await.expect("parse turns json");
        if let Some(turn) = body["turns"]
            .as_array()
            .and_then(|arr| arr.iter().find(|t| t["id"].as_str() == Some(turn_id)))
            && matches!(
                turn["status"].as_str(),
                Some("completed" | "failed" | "interrupted")
            )
        {
            return turn.clone();
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for turn {turn_id} to reach terminal state"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

const TEST_WEB_ORIGIN: &str = "http://localhost:4173";

fn authed_post(
    client: &reqwest::Client,
    url: String,
    jar: &CookieJar,
    csrf: &str,
) -> reqwest::RequestBuilder {
    client
        .post(url)
        .header(header::ORIGIN, TEST_WEB_ORIGIN)
        .header(header::COOKIE, jar.header_value())
        .header(CSRF_HEADER_NAME, csrf)
}

#[tokio::test]
async fn e2e_server_end_to_end_self_test() {
    let handle = start_e2e_server(E2eServerConfig {
        web_origin: TEST_WEB_ORIGIN.to_string(),
        app_port: 0,
        oidc_redirect_uri: None,
        allowed_subject: "owner-sub-001".to_string(),
    })
    .await
    .expect("start e2e server");

    let app_url = handle.readiness().app_url.clone();
    let control_url = handle.readiness().control_url.clone();
    let client = no_redirect_client();

    // 0. Private control plane must NOT be exposed on the app router.
    let probe_control_on_app = client
        .get(format!("{app_url}/__e2e/harness/calls"))
        .send()
        .await
        .expect("probe control on app");
    assert_eq!(probe_control_on_app.status(), StatusCode::NOT_FOUND);

    // 1. Unauthorized subject rejection via real OIDC flow.
    let set_sub = client
        .post(format!("{control_url}/__e2e/oidc/subject"))
        .json(&json!({ "subject": "unauthorized-user-999" }))
        .send()
        .await
        .expect("set oidc subject");
    assert_eq!(set_sub.status(), StatusCode::OK);

    let (unauth_status, unauth_jar, _) = perform_oidc_login(&client, &app_url).await;
    assert_eq!(unauth_status, StatusCode::FORBIDDEN);
    assert!(unauth_jar.get(SESSION_COOKIE_NAME).is_none());

    // Restore authorized owner subject and log in cleanly.
    client
        .post(format!("{control_url}/__e2e/oidc/subject"))
        .json(&json!({ "subject": "owner-sub-001" }))
        .send()
        .await
        .expect("restore oidc subject");
    let (ok_status, jar, redirect_loc) = perform_oidc_login(&client, &app_url).await;
    assert_eq!(ok_status, StatusCode::SEE_OTHER);
    assert_eq!(redirect_loc.as_deref(), Some("http://localhost:4173/"));
    let csrf = jar
        .get(CSRF_COOKIE_NAME)
        .expect("csrf cookie set")
        .to_string();

    let me: Value = client
        .get(format!("{app_url}/api/v1/auth/me"))
        .header(header::COOKIE, jar.header_value())
        .send()
        .await
        .expect("GET /auth/me")
        .json()
        .await
        .expect("parse auth/me");
    assert_eq!(me["subject"], "owner-sub-001");

    // Verify providers & capabilities & seeded agents without CLI auth records.
    let providers: Value = client
        .get(format!("{app_url}/api/v1/chat/providers"))
        .header(header::COOKIE, jar.header_value())
        .send()
        .await
        .expect("GET /chat/providers")
        .json()
        .await
        .expect("parse providers");
    let provs = providers["providers"].as_array().expect("providers array");
    let codex_p = provs
        .iter()
        .find(|p| p["runtime_kind"] == "codex")
        .expect("codex provider");
    assert_eq!(codex_p["capabilities"]["supports_steer"], true);
    assert_eq!(codex_p["capabilities"]["supports_native_compact"], true);
    let agy_p = provs
        .iter()
        .find(|p| p["runtime_kind"] == "antigravity")
        .expect("antigravity provider");
    assert_eq!(agy_p["capabilities"]["supports_steer"], true);
    assert_eq!(agy_p["capabilities"]["supports_native_compact"], false);
    let cur_p = provs
        .iter()
        .find(|p| p["runtime_kind"] == "cursor_cloud")
        .expect("cursor provider");
    assert_eq!(cur_p["capabilities"]["supports_steer"], false);
    assert_eq!(cur_p["capabilities"]["supports_native_compact"], false);

    // 2. Create a product-scoped Codex chat session for streaming, approval, steer, stop, compact.
    let sess_resp = authed_post(
        &client,
        format!("{app_url}/api/v1/chat/sessions"),
        &jar,
        &csrf,
    )
    .json(&json!({
        "agent_id": "agent_codex",
        "title": "E2E Codex Session",
        "scope_kind": "product",
        "product_id": "prod_dispatch",
        "autonomy_override": "approval_required"
    }))
    .send()
    .await
    .expect("create chat session");
    assert_eq!(sess_resp.status(), StatusCode::CREATED);
    let sess: Value = sess_resp.json().await.expect("parse chat session");
    let session_id = sess["session"]["id"]
        .as_str()
        .expect("session id")
        .to_string();

    // 3. Gated streaming directive.
    let stream_turn: Value = authed_post(
        &client,
        format!("{app_url}/api/v1/chat/sessions/{session_id}/turns"),
        &jar,
        &csrf,
    )
    .json(&json!({ "content": r#"[[e2e:stream chunks="alpha|beta|gamma" gate=stream_g1]]"# }))
    .send()
    .await
    .expect("submit stream turn")
    .json()
    .await
    .expect("parse stream turn");
    let stream_turn_id = stream_turn["turn"]["id"].as_str().expect("turn id");

    let wait_resp = client
        .get(format!(
            "{control_url}/__e2e/gates/stream_g1/wait?timeout_ms=5000"
        ))
        .send()
        .await
        .expect("wait gate");
    assert_eq!(wait_resp.status(), StatusCode::OK);

    let rel_resp = client
        .post(format!("{control_url}/__e2e/gates/stream_g1/release"))
        .send()
        .await
        .expect("release gate");
    assert_eq!(rel_resp.status(), StatusCode::OK);

    let done_stream =
        poll_turn_terminal(&client, &app_url, &jar, &session_id, stream_turn_id).await;
    assert_eq!(done_stream["status"], "completed");

    // 4. Mid-turn approval directive -> Decision Inbox -> live resume.
    let appr_turn: Value = authed_post(
        &client,
        format!("{app_url}/api/v1/chat/sessions/{session_id}/turns"),
        &jar,
        &csrf,
    )
    .json(&json!({ "content": r#"[[e2e:approval action="cargo test"]]"# }))
    .send()
    .await
    .expect("submit approval turn")
    .json()
    .await
    .expect("parse approval turn");
    let appr_turn_id = appr_turn["turn"]["id"].as_str().expect("appr turn id");

    // Wait for approval_requested event with decision_card_id.
    let mut approval_card_id: Option<String> = None;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while tokio::time::Instant::now() < deadline {
        let evs: Value = client
            .get(format!(
                "{app_url}/api/v1/chat/sessions/{session_id}/events"
            ))
            .header(header::COOKIE, jar.header_value())
            .send()
            .await
            .expect("list events")
            .json()
            .await
            .expect("parse events");
        if let Some(cid) = evs["events"].as_array().and_then(|arr| {
            arr.iter()
                .find(|e| e["event_type"] == "approval_requested")
                .and_then(|e| e["payload"]["decision_card_id"].as_str())
        }) {
            approval_card_id = Some(cid.to_string());
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let approval_card_id = approval_card_id.expect("approval decision_card_id observed");

    let resolve_resp = authed_post(
        &client,
        format!("{app_url}/api/v1/chat/sessions/{session_id}/approvals/{approval_card_id}/resolve"),
        &jar,
        &csrf,
    )
    .json(&json!({ "approve": true, "note": "Ship it" }))
    .send()
    .await
    .expect("resolve approval");
    assert_eq!(resolve_resp.status(), StatusCode::OK);

    let done_appr = poll_turn_terminal(&client, &app_url, &jar, &session_id, appr_turn_id).await;
    assert_eq!(done_appr["status"], "completed");

    // 5. Hold + Steer directive.
    let steer_turn: Value = authed_post(
        &client,
        format!("{app_url}/api/v1/chat/sessions/{session_id}/turns"),
        &jar,
        &csrf,
    )
    .json(&json!({ "content": "[[e2e:hold gate=steer_g1]]" }))
    .send()
    .await
    .expect("submit hold/steer turn")
    .json()
    .await
    .expect("parse steer turn");
    let steer_turn_id = steer_turn["turn"]["id"].as_str().expect("steer turn id");

    assert_eq!(
        client
            .get(format!(
                "{control_url}/__e2e/gates/steer_g1/wait?timeout_ms=5000"
            ))
            .send()
            .await
            .expect("wait steer gate")
            .status(),
        StatusCode::OK
    );

    let steer_resp = authed_post(
        &client,
        format!("{app_url}/api/v1/chat/sessions/{session_id}/turns/{steer_turn_id}/steer"),
        &jar,
        &csrf,
    )
    .json(&json!({ "content": "add edge cases" }))
    .send()
    .await
    .expect("steer turn");
    assert_eq!(steer_resp.status(), StatusCode::OK);

    let done_steer = poll_turn_terminal(&client, &app_url, &jar, &session_id, steer_turn_id).await;
    assert_eq!(done_steer["status"], "completed");

    // 6. Hold + Stop directive.
    let stop_turn: Value = authed_post(
        &client,
        format!("{app_url}/api/v1/chat/sessions/{session_id}/turns"),
        &jar,
        &csrf,
    )
    .json(&json!({ "content": "[[e2e:hold gate=stop_g1]]" }))
    .send()
    .await
    .expect("submit hold/stop turn")
    .json()
    .await
    .expect("parse stop turn");
    let stop_turn_id = stop_turn["turn"]["id"].as_str().expect("stop turn id");

    assert_eq!(
        client
            .get(format!(
                "{control_url}/__e2e/gates/stop_g1/wait?timeout_ms=5000"
            ))
            .send()
            .await
            .expect("wait stop gate")
            .status(),
        StatusCode::OK
    );

    let stop_resp = authed_post(
        &client,
        format!("{app_url}/api/v1/chat/sessions/{session_id}/turns/{stop_turn_id}/interrupt"),
        &jar,
        &csrf,
    )
    .json(&json!({ "reason": "owner stop" }))
    .send()
    .await
    .expect("interrupt turn");
    assert_eq!(stop_resp.status(), StatusCode::OK);

    let done_stop = poll_turn_terminal(&client, &app_url, &jar, &session_id, stop_turn_id).await;
    assert_eq!(done_stop["status"], "interrupted");

    // 7. Native compaction (`ok` preserves handle) + fallback compaction (`expired` resets handle with summary).
    let compact_ok = authed_post(
        &client,
        format!("{app_url}/api/v1/chat/sessions/{session_id}/compact"),
        &jar,
        &csrf,
    )
    .send()
    .await
    .expect("compact ok");
    assert_eq!(compact_ok.status(), StatusCode::OK);
    let compact_ok_body: Value = compact_ok.json().await.expect("parse compact ok");
    assert_eq!(compact_ok_body["context_usage"]["used_tokens"], 1200);

    let handle_reused_turn: Value = authed_post(
        &client,
        format!("{app_url}/api/v1/chat/sessions/{session_id}/turns"),
        &jar,
        &csrf,
    )
    .json(&json!({ "content": "[[e2e:handle]]" }))
    .send()
    .await
    .expect("handle check turn")
    .json()
    .await
    .expect("parse handle check turn");
    let reused_tid = handle_reused_turn["turn"]["id"].as_str().unwrap();
    assert_eq!(
        poll_turn_terminal(&client, &app_url, &jar, &session_id, reused_tid).await["status"],
        "completed"
    );

    client
        .post(format!("{control_url}/__e2e/compact-mode"))
        .json(&json!({ "mode": "expired" }))
        .send()
        .await
        .expect("set compact expired");
    let compact_exp = authed_post(
        &client,
        format!("{app_url}/api/v1/chat/sessions/{session_id}/compact"),
        &jar,
        &csrf,
    )
    .send()
    .await
    .expect("compact expired");
    assert_eq!(compact_exp.status(), StatusCode::OK);

    let handle_fresh_turn: Value = authed_post(
        &client,
        format!("{app_url}/api/v1/chat/sessions/{session_id}/turns"),
        &jar,
        &csrf,
    )
    .json(&json!({ "content": "[[e2e:handle]]" }))
    .send()
    .await
    .expect("handle fresh turn")
    .json()
    .await
    .expect("parse handle fresh turn");
    let fresh_tid = handle_fresh_turn["turn"]["id"].as_str().unwrap();
    assert_eq!(
        poll_turn_terminal(&client, &app_url, &jar, &session_id, fresh_tid).await["status"],
        "completed"
    );

    // Inspect session messages for exact expected outputs.
    let detail: Value = client
        .get(format!("{app_url}/api/v1/chat/sessions/{session_id}"))
        .header(header::COOKIE, jar.header_value())
        .send()
        .await
        .expect("get chat detail")
        .json()
        .await
        .expect("parse chat detail");
    let msg_contents: Vec<&str> = detail["messages"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|m| m["content"].as_str())
        .collect();
    assert!(msg_contents.contains(&"alphabetagamma"));
    assert!(msg_contents.iter().any(|c| c.starts_with("APPROVED:")));
    assert!(
        msg_contents
            .iter()
            .any(|c| c.contains("Working... STEERED:add edge cases"))
    );
    assert!(
        msg_contents.iter().any(|c| c.contains("(REUSED)")),
        "expected reused handle output in {msg_contents:?}"
    );
    assert!(
        msg_contents
            .iter()
            .any(|c| c.contains("(FRESH) SUMMARY:yes")),
        "expected fresh handle with summary in {msg_contents:?}"
    );

    // Verify harness calls endpoint recorded steers & interrupt & compact outcomes.
    let calls: Value = client
        .get(format!("{control_url}/__e2e/harness/calls"))
        .send()
        .await
        .expect("get harness calls")
        .json()
        .await
        .expect("parse harness calls");
    let call_arr = calls["calls"].as_array().expect("calls array");
    assert!(
        call_arr
            .iter()
            .any(|c| c["steers"] == json!(["add edge cases"]))
    );
    assert!(call_arr.iter().any(|c| c["interrupted"] == true));
    assert!(call_arr.iter().any(|c| c["compact_outcome"] == "ok"));
    assert!(call_arr.iter().any(|c| c["compact_outcome"] == "expired"));

    // 8. Inline worker question via [[e2e:question text="..."]] + control plane worker question.
    let q_turn: Value = authed_post(
        &client,
        format!("{app_url}/api/v1/chat/sessions/{session_id}/turns"),
        &jar,
        &csrf,
    )
    .json(&json!({ "content": r#"[[e2e:question text="Which deployment tier?"]]"# }))
    .send()
    .await
    .expect("submit question turn")
    .json()
    .await
    .expect("parse question turn");
    let q_tid = q_turn["turn"]["id"].as_str().unwrap();
    assert_eq!(
        poll_turn_terminal(&client, &app_url, &jar, &session_id, q_tid).await["status"],
        "completed"
    );

    let worker_q_resp = client
        .post(format!("{control_url}/__e2e/worker/question"))
        .json(&json!({
            "question": "Should we enable feature flag X?",
            "options": ["Enable", "Keep disabled"]
        }))
        .send()
        .await
        .expect("POST /__e2e/worker/question");
    assert_eq!(worker_q_resp.status(), StatusCode::CREATED);

    // 8b. Comms room [[e2e:reply to="@Antigravity Reviewer" text="..."]] mentions Agent 2 cleanly
    //     without retriggering earlier transcript directives.
    let room_resp = authed_post(
        &client,
        format!("{app_url}/api/v1/comms/rooms"),
        &jar,
        &csrf,
    )
    .json(&json!({
        "title": "E2E Directive Room",
        "participant_agent_ids": ["agent_codex", "agent_antigravity"],
        "initial_message": r#"[[e2e:reply to="@Antigravity Reviewer" text="verify this patch"]]"#,
        "mentioned_agent_ids": ["agent_codex"]
    }))
    .send()
    .await
    .expect("create comms room");
    assert_eq!(room_resp.status(), StatusCode::CREATED);
    let room_body: Value = room_resp.json().await.expect("parse room body");
    let room_id = room_body["room"]["id"].as_str().expect("room id");

    let room_deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let mut saw_agy_reply = false;
    while tokio::time::Instant::now() < room_deadline {
        let rd: Value = client
            .get(format!("{app_url}/api/v1/comms/rooms/{room_id}"))
            .header(header::COOKIE, jar.header_value())
            .send()
            .await
            .expect("get room detail")
            .json()
            .await
            .expect("parse room detail");
        if let Some(msgs) = rd["messages"].as_array()
            && msgs.iter().any(|m| {
                m["sender_agent_id"].as_str() == Some("agent_antigravity")
                    && m["content"]
                        .as_str()
                        .is_some_and(|c| c.contains("ACK:") && c.contains("verify this patch"))
            })
        {
            saw_agy_reply = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(30)).await;
    }
    assert!(
        saw_agy_reply,
        "Antigravity Reviewer must respond cleanly to Codex's [[e2e:reply ...]] mention without retriggering earlier directives"
    );

    // 9. Reset wipes chat sessions and harness calls while preserving seeded baseline.
    let reset_resp = client
        .post(format!("{control_url}/__e2e/reset"))
        .send()
        .await
        .expect("POST /__e2e/reset");
    assert_eq!(reset_resp.status(), StatusCode::OK);

    let sessions_after: Value = client
        .get(format!("{app_url}/api/v1/chat/sessions"))
        .header(header::COOKIE, jar.header_value())
        .send()
        .await
        .expect("list sessions after reset")
        .json()
        .await
        .expect("parse sessions after reset");
    assert_eq!(sessions_after["sessions"].as_array().unwrap().len(), 0);

    let calls_after: Value = client
        .get(format!("{control_url}/__e2e/harness/calls"))
        .send()
        .await
        .expect("calls after reset")
        .json()
        .await
        .expect("parse calls after reset");
    assert_eq!(calls_after["calls"].as_array().unwrap().len(), 0);

    handle.shutdown().await;
}

#[test]
fn e2e_server_binary_emits_readiness_json_and_exits_cleanly() {
    let bin = env!("CARGO_BIN_EXE_dispatch-e2e-server");
    let mut child = Command::new(bin)
        .args(["--web-origin", "http://localhost:4173", "--app-port", "0"])
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn dispatch-e2e-server binary");

    let stdout = child.stdout.take().expect("child stdout");
    let mut reader = BufReader::new(stdout);
    let mut line = String::new();
    reader
        .read_line(&mut line)
        .expect("read readiness JSON line");
    let ready: E2eReadinessInfo =
        serde_json::from_str(line.trim()).expect("valid JSON readiness line");
    assert!(ready.app_url.starts_with("http://127.0.0.1:"));
    assert!(ready.idp_url.starts_with("http://127.0.0.1:"));
    assert!(ready.control_url.starts_with("http://127.0.0.1:"));

    #[cfg(unix)]
    {
        // Send graceful SIGTERM via `/bin/kill` (zero unsafe code).
        let pid = child.id().to_string();
        let kill_status = Command::new("kill")
            .args(["-TERM", &pid])
            .status()
            .expect("send SIGTERM");
        assert!(kill_status.success());
    }
    #[cfg(not(unix))]
    {
        let _ = child.kill();
    }

    let status = child.wait().expect("wait for dispatch-e2e-server exit");
    assert!(
        status.success(),
        "dispatch-e2e-server should exit cleanly on SIGTERM, got: {status}"
    );
}
