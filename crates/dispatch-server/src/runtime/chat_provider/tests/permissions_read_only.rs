use super::super::*;
use super::helpers::{ScriptedAcpTransport, sample_turn_request};

#[test]
fn safe_read_only_shell_command_allows_curated_and_rejects_adversarial_inputs() {
    let ws_dir = tempfile::tempdir().expect("workspace tempdir");
    std::fs::create_dir_all(ws_dir.path().join(".git")).unwrap();
    std::fs::write(
        ws_dir.path().join(".git/config"),
        "[core]\n\trepositoryformatversion = 0\n\tfilemode = true\n\tbare = false\n",
    )
    .unwrap();
    std::fs::create_dir_all(ws_dir.path().join("src")).unwrap();
    std::fs::create_dir_all(ws_dir.path().join("crates/dispatch-server/src")).unwrap();
    std::fs::write(ws_dir.path().join("README.md"), "# readme\n").unwrap();
    std::fs::write(ws_dir.path().join("Cargo.toml"), "[package]\n").unwrap();
    std::fs::write(
        ws_dir.path().join("crates/dispatch-server/src/lib.rs"),
        "pub fn ok() {}\n",
    )
    .unwrap();
    let ws_str = ws_dir.path().to_str().unwrap();

    let allowed = [
        "ls -la",
        "cat README.md",
        "rg foo src",
        "rg --glob '*.rs' CommsRuntimeEngine crates",
        "rg -g 'src/*.ts' CommsRuntimeEngine crates",
        "rg --files src",
        "grep -n pattern crates/dispatch-server/src/lib.rs",
        "egrep -n pattern crates/dispatch-server/src/lib.rs",
        "fgrep -i pattern README.md",
        "git status",
        "git status --short",
        "git log -n 5",
        "git log --oneline -n 10",
        "git log -p --no-ext-diff --no-textconv -n 5",
        "git diff --no-ext-diff --no-textconv",
        "git diff --no-ext-diff --no-textconv --stat main..HEAD",
        "git show --no-ext-diff --no-textconv HEAD",
        "git rev-parse --abbrev-ref HEAD",
        "git ls-files",
        "git ls-tree HEAD",
        "git describe --tags",
        "git blame --no-textconv Cargo.toml",
        "git shortlog -sn",
        "git grep approval_bridge crates",
        "git cat-file -t HEAD",
        "git merge-base main HEAD",
        "git rev-list --count HEAD",
        "git branch",
        "git branch -a",
        "git branch --list 'feat/*'",
        "git branch --show-current",
        "git tag -l",
        "git tag --list 'v*'",
        "git remote",
        "git remote -v",
        "git remote --verbose",
        "find src -name '*.rs'",
        "pwd",
        "wc -l Cargo.toml",
        "head -n 20 Cargo.toml",
        "tail -n 20 Cargo.toml",
        "stat Cargo.toml",
        "file Cargo.toml",
        "tree crates",
        "which git",
        "uname -a",
        "whoami",
        "id",
    ];
    for cmd in allowed {
        assert!(
            is_safe_read_only_shell_command(cmd, Some(ws_str)),
            "expected safe read-only command to be ALLOWED with valid workspace_root: `{cmd}`"
        );
        assert!(
            !is_safe_read_only_shell_command(cmd, None),
            "expected command to FAIL CLOSED when workspace_root is None: `{cmd}`"
        );
    }

    // Workspace-confined positive checks.
    assert!(is_safe_read_only_shell_command(
        "cat src/lib.rs",
        Some(ws_str)
    ));
    assert!(is_safe_read_only_shell_command(
        "git -C src status",
        Some(ws_str)
    ));
    assert!(is_safe_read_only_shell_argv(
        &["git".into(), "log".into(), "-n".into(), "5".into()],
        Some(ws_str)
    ));

    let rejected = [
        "",
        "   ",
        "ls\0",
        "ls\nrm -rf /",
        "ls\r",
        "ls; rm -rf /",
        "cat a && touch b",
        "cat a || touch b",
        "git status | sh",
        "ls &",
        "cat $(whoami)",
        "cat ${HOME}",
        "cat `id`",
        "cat \"$(whoami)\"",
        "cat \"$HOME\"",
        "cat 'unclosed",
        "cat \"unclosed",
        "cat a > out.txt",
        "cat < /etc/passwd",
        "ls \\; rm -rf /",
        // Finding 1: recursive grep / pathless grep / unsafe rg flags & globs / pathless rg.
        "grep -rn pattern crates/dispatch-server/src",
        "grep -r pattern src",
        "grep -R pattern src",
        "grep --recursive pattern src",
        "grep -S pattern src/lib.rs",
        "grep -d read pattern src",
        "grep --directories=read pattern src",
        "grep --devices=read pattern src/lib.rs",
        "grep -f pat.txt src/lib.rs",
        "grep --file=pat.txt src/lib.rs",
        "grep pattern",
        "grep pattern .",
        "egrep -r pattern src",
        "fgrep -r pattern src",
        "rg foo",
        "rg foo .",
        "rg foo ./",
        "rg --files",
        "rg --files .",
        "rg -r replacement foo src",
        "rg --replace replacement foo src",
        "rg -u foo src",
        "rg --unrestricted foo src",
        "rg --no-ignore foo src",
        "rg --no-ignore-vcs foo src",
        "rg --hidden foo src",
        "rg -. foo src",
        "rg -L foo src",
        "rg --follow foo src",
        "rg --glob '.*' foo src",
        "rg --glob '.env' foo src",
        "rg --glob '*.env' foo src",
        "rg --glob '*' foo src",
        "rg -g '*.key' foo src",
        "rg -g '*.pem' foo src",
        "rg --iglob '*secret*' foo src",
        "rg --glob '../*.rs' foo src",
        "rg --pre sh foo src",
        "rg --pre=sh foo src",
        "rg --pre-glob='*' foo src",
        "rg -f .env foo src",
        "rg --file=.env foo src",
        // Finding 2: unquoted shell globs, brace expansion, tilde, history, comments, and
        // glob/brace characters even inside quoted path operands.
        "cat [.]env",
        "cat '[.]env'",
        "cat config/*",
        "cat 'config/*'",
        "cat {.,/etc/passwd}",
        "cat '{.,/etc/passwd}'",
        "cat {.,..}/{.,..}/[.]env",
        "cat '{.,..}/{.,..}/[.]env'",
        "ls *.rs",
        "cat foo?bar",
        "cat 'foo?bar'",
        "ls ~",
        "ls !foo",
        "ls #comment",
        // Finding 4: git diff / git show / patch-generating git log without `--no-ext-diff --no-textconv`.
        "git diff",
        "git diff --stat main..HEAD",
        "git diff --no-ext-diff",
        "git diff --no-textconv",
        "git show HEAD",
        "git show --no-ext-diff HEAD",
        "git show --no-textconv HEAD",
        "git log -p -n 5",
        "git log --patch -n 5",
        "git log -p --no-ext-diff -n 5",
        "git log -S secret -n 5",
        "git log -G secret -n 5",
        "cat .env",
        "cat .env.local",
        "cat .env.production",
        "cat ~/.ssh/id_rsa",
        "cat /root/.ssh/id_ed25519",
        "cat id_ecdsa",
        "cat /etc/shadow",
        "cat /etc/passwd",
        "cat config/credentials.json",
        "cat oauth-token.json",
        "cat antigravity-oauth.json",
        "cat auth.json",
        "cat host.json",
        "cat .netrc",
        "cat .pgpass",
        "cat .npmrc",
        "cat secrets/db.txt",
        "cat private_key.txt",
        "cat tls/server.pem",
        "cat tls/server.key",
        "cat ../escape.txt",
        "git show --no-ext-diff --no-textconv HEAD:.env",
        "git -c core.pager=sh log",
        "git --config-env=core.pager=PAGER log",
        "git --git-dir=/tmp/g status",
        "git --work-tree=/tmp/w status",
        "git --exec-path=/tmp status",
        "git diff --no-ext-diff --no-textconv --output=/tmp/out",
        "git diff --no-ext-diff --no-textconv -o /tmp/out",
        "git diff --ext-diff",
        "git push origin main",
        "git commit -m oops",
        "git branch -D foo",
        "git branch -d foo",
        "git branch -M main",
        "git branch new_branch",
        "git tag v1.0.0",
        "git tag -d v1.0.0",
        "git remote add origin https://example.com/repo.git",
        "git remote show origin",
        "git remote show",
        "find . -exec sh {} \\;",
        "find . -execdir sh {} +",
        "find . -ok rm {} +",
        "find . -delete",
        "find . -fls /tmp/out",
        "find . -fprint /tmp/out",
        "find . -fprint0 /tmp/out",
        "find . -fprintf /tmp/out '%p'",
        "find . -f /etc",
        "sed -i 's/a/b/' README.md",
        "awk '{print}' README.md",
        "xargs echo",
        "env",
        "printenv",
        "export FOO=1",
        "bash -c 'ls'",
        "sh -c 'ls'",
        "zsh -c 'ls'",
        "python3 -c 'print(1)'",
        "node -e 'console.log(1)'",
        "curl https://example.com",
        "wget https://example.com",
        "rm -rf /tmp/x",
        "touch foo",
        "mkdir foo",
        "tee out.txt",
        "sudo ls",
        "./ls",
        "/bin/ls",
        "tail -f app.log",
        "tree -o out.txt",
    ];
    for cmd in rejected {
        assert!(
            !is_safe_read_only_shell_command(cmd, Some(ws_str)),
            "expected adversarial/unsafe command to be REJECTED with valid workspace_root: `{cmd}`"
        );
        assert!(
            !is_safe_read_only_shell_command(cmd, None),
            "expected adversarial/unsafe command to be REJECTED with None workspace_root: `{cmd}`"
        );
    }

    // Workspace confinement rejections when workspace_root is known.
    assert!(!is_safe_read_only_shell_command(
        "cat /etc/hosts",
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_shell_command(
        "cat ../other/file.rs",
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_shell_command(
        "git -C /etc status",
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_shell_argv(
        &["ls;".into(), "rm".into()],
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_shell_argv(
        &["cat".into(), "[.]env".into()],
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_shell_argv(
        &["cat".into(), "{.,/etc/passwd}".into()],
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_shell_argv(
        &["cat".into(), "config/*".into()],
        Some(ws_str)
    ));
    assert!(!is_confined_read_only_path("README.md", None));
    assert!(!is_confined_read_only_path("[.]env", Some(ws_str)));
    assert!(!is_confined_read_only_path("config/*", Some(ws_str)));
    assert!(!is_confined_read_only_path("{.,/etc/passwd}", Some(ws_str)));
    assert!(!is_confined_read_only_path("foo?bar", Some(ws_str)));
    assert!(!is_safe_read_only_shell_command(
        "cat README.md",
        Some("/tmp/nonexistent_ws_dir_for_dispatch_test_999999")
    ));
}

#[tokio::test]
async fn acp_approval_required_comms_room_auto_approves_mcp_and_safe_read_only_and_routes_mutations_to_bridge()
 {
    struct RecordingDenyBridge {
        requests: Arc<StdMutex<Vec<(ActionType, String)>>>,
    }
    #[async_trait]
    impl ChatApprovalBridge for RecordingDenyBridge {
        async fn request_approval(&self, req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            self.requests
                .lock()
                .unwrap()
                .push((req.action, req.summary.clone()));
            let card_id = DecisionCardId::new("card_acp_ro_test").unwrap();
            let (tx, rx) = oneshot::channel();
            let _ = tx.send(ChatApprovalDecision::Rejected {
                decision_card_id: Some(card_id.clone()),
                resolution: "rejected".to_string(),
                reason: Some("declined in test".to_string()),
            });
            Some(PendingChatApproval::new(card_id, rx, || false))
        }
    }

    let transport = Arc::new(ScriptedAcpTransport::new());
    let outcomes: Arc<StdMutex<Vec<Value>>> = Arc::new(StdMutex::new(Vec::new()));
    let outcomes_c = Arc::clone(&outcomes);

    transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let outcomes_c = Arc::clone(&outcomes_c);
        async move {
            let init = rx.recv().await.expect("initialize");
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": init["id"],
                "result": { "protocolVersion": 1 }
            }))
            .await
            .unwrap();

            let snew = rx.recv().await.expect("session/new");
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": snew["id"],
                "result": { "sessionId": "acp_comms_approval_req_1" }
            }))
            .await
            .unwrap();

            let prompt = rx.recv().await.expect("session/prompt");

            let perm_requests = vec![
                // 1. Verified room-scoped Dispatch MCP -> AUTO-APPROVED (`auto_approved_comms_room_mcp`).
                (
                    3001,
                    json!({
                        "sessionId": "acp_comms_approval_req_1",
                        "toolCall": {
                            "kind": "mcp",
                            "serverName": "dispatch",
                            "toolName": "post_room_message",
                            "title": "Post room message",
                            "rawInput": {
                                "room_id": "room_safe_1",
                                "content": "Checking code."
                            }
                        },
                        "options": [
                            { "optionId": "allow_1", "kind": "allow_once" },
                            { "optionId": "reject_1", "kind": "reject_once" }
                        ]
                    }),
                ),
                // 2. Safe read inspection -> AUTO-APPROVED (`auto_approved_read_only_inspection`).
                (
                    3002,
                    json!({
                        "sessionId": "acp_comms_approval_req_1",
                        "toolCall": {
                            "kind": "read",
                            "title": "Read README.md",
                            "rawInput": { "path": "README.md" }
                        },
                        "options": [
                            { "optionId": "allow_2", "kind": "allow_once" },
                            { "optionId": "reject_2", "kind": "reject_once" }
                        ]
                    }),
                ),
                // 3. Safe search inspection -> AUTO-APPROVED (`auto_approved_read_only_inspection`).
                (
                    3003,
                    json!({
                        "sessionId": "acp_comms_approval_req_1",
                        "toolCall": {
                            "kind": "search",
                            "title": "Search symbol",
                            "rawInput": { "query": "CommsRuntimeEngine", "path": "crates" }
                        },
                        "options": [
                            { "optionId": "allow_3", "kind": "allow_once" },
                            { "optionId": "reject_3", "kind": "reject_once" }
                        ]
                    }),
                ),
                // 4. Safe read-only execute (`git status`) -> AUTO-APPROVED (`auto_approved_read_only_inspection`).
                (
                    3004,
                    json!({
                        "sessionId": "acp_comms_approval_req_1",
                        "toolCall": {
                            "kind": "execute",
                            "title": "git status",
                            "rawInput": { "command": "git status" }
                        },
                        "options": [
                            { "optionId": "allow_4", "kind": "allow_once" },
                            { "optionId": "reject_4", "kind": "reject_once" }
                        ]
                    }),
                ),
                // 5. Sensitive read (`.env`) -> MUST hit approval_bridge!
                (
                    3005,
                    json!({
                        "sessionId": "acp_comms_approval_req_1",
                        "toolCall": {
                            "kind": "read",
                            "title": "Read .env",
                            "rawInput": { "path": ".env" }
                        },
                        "options": [
                            { "optionId": "allow_5", "kind": "allow_once" },
                            { "optionId": "reject_5", "kind": "reject_once" }
                        ]
                    }),
                ),
                // 6. Local file edit -> MUST hit approval_bridge!
                (
                    3006,
                    json!({
                        "sessionId": "acp_comms_approval_req_1",
                        "toolCall": {
                            "kind": "edit",
                            "title": "Edit src/lib.rs",
                            "rawInput": { "path": "src/lib.rs", "content": "fn main() {}" }
                        },
                        "options": [
                            { "optionId": "allow_6", "kind": "allow_once" },
                            { "optionId": "reject_6", "kind": "reject_once" }
                        ]
                    }),
                ),
                // 7. External git push -> MUST hit approval_bridge!
                (
                    3007,
                    json!({
                        "sessionId": "acp_comms_approval_req_1",
                        "toolCall": {
                            "kind": "execute",
                            "title": "git push origin main",
                            "rawInput": { "command": "git push origin main" }
                        },
                        "options": [
                            { "optionId": "allow_7", "kind": "allow_once" },
                            { "optionId": "reject_7", "kind": "reject_once" }
                        ]
                    }),
                ),
                // 8. Non-room Dispatch MCP tool (`open_agent_room`) -> MUST hit approval_bridge!
                (
                    3008,
                    json!({
                        "sessionId": "acp_comms_approval_req_1",
                        "toolCall": {
                            "kind": "mcp",
                            "serverName": "dispatch",
                            "toolName": "open_agent_room",
                            "title": "Open agent room",
                            "rawInput": { "title": "Other" }
                        },
                        "options": [
                            { "optionId": "allow_8", "kind": "allow_once" },
                            { "optionId": "reject_8", "kind": "reject_once" }
                        ]
                    }),
                ),
            ];

            for (id, params) in perm_requests {
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "method": "session/request_permission",
                    "params": params
                }))
                .await
                .unwrap();
                let reply = rx.recv().await.expect("permission reply");
                outcomes_c
                    .lock()
                    .unwrap()
                    .push(reply["result"]["outcome"].clone());
            }

            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "done" }
            }))
            .await
            .unwrap();
        }
    });

    let ws_dir = tempfile::tempdir().expect("acp ws tempdir");
    std::fs::create_dir_all(ws_dir.path().join(".git")).unwrap();
    std::fs::write(
        ws_dir.path().join(".git/config"),
        "[core]\n\trepositoryformatversion = 0\n\tbare = false\n",
    )
    .unwrap();
    std::fs::create_dir_all(ws_dir.path().join("crates")).unwrap();
    std::fs::write(ws_dir.path().join("README.md"), "# readme\n").unwrap();

    let provider = AcpChatProvider::cursor_local_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );
    let mut req = sample_turn_request("t_comms_acp_ar", 1, ChatAutonomyMode::ApprovalRequired);
    req.working_directory = Some(ws_dir.path().to_str().unwrap().to_string());
    let mut bridge_cfg = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_comms_acp_ar"),
    )
    .with_comms_room_scoped(true);
    bridge_cfg.extra_env.insert(
        "DISPATCH_COMMS_ROOM_ID".to_string(),
        "room_safe_1".to_string(),
    );
    req.mcp_bridge = Some(bridge_cfg);
    let bridge_requests: Arc<StdMutex<Vec<(ActionType, String)>>> =
        Arc::new(StdMutex::new(Vec::new()));
    req.approval_bridge = Some(Arc::new(RecordingDenyBridge {
        requests: Arc::clone(&bridge_requests),
    }));

    let (ev_tx, mut ev_rx) = mpsc::channel(32);
    provider.run_turn(req, ev_tx).await.expect("turn succeeds");

    let recorded = outcomes.lock().unwrap();
    assert_eq!(recorded.len(), 8);
    assert_eq!(
        recorded[0],
        json!({ "outcome": "selected", "optionId": "allow_1" })
    );
    assert_eq!(
        recorded[1],
        json!({ "outcome": "selected", "optionId": "allow_2" })
    );
    assert_eq!(
        recorded[2],
        json!({ "outcome": "selected", "optionId": "allow_3" })
    );
    assert_eq!(
        recorded[3],
        json!({ "outcome": "selected", "optionId": "allow_4" })
    );
    for idx in 4..8 {
        assert_eq!(
            recorded[idx],
            json!({ "outcome": "selected", "optionId": format!("reject_{}", idx + 1) }),
            "request #{} must be routed to approval_bridge and rejected",
            idx + 1
        );
    }
    assert_eq!(
        bridge_requests.lock().unwrap().len(),
        4,
        "requests 5..=8 must hit approval_bridge"
    );

    let mut auto_resolutions = Vec::new();
    while let Ok(ev) = ev_rx.try_recv() {
        if let ChatTurnEvent::ApprovalResolved {
            approved: true,
            resolution,
            ..
        } = ev
        {
            auto_resolutions.push(resolution);
        }
    }
    assert_eq!(
        auto_resolutions,
        vec![
            "auto_approved_comms_room_mcp".to_string(),
            "auto_approved_read_only_inspection".to_string(),
            "auto_approved_read_only_inspection".to_string(),
            "auto_approved_read_only_inspection".to_string(),
        ]
    );
}

#[test]
fn safe_read_only_inspection_enforces_confinement_sensitive_dotfiles_option_grammars_and_utf8() {
    // High #1: When workspace_root is None, reject ALL absolute paths, home paths, Windows
    // drive/UNC paths, `..` traversals, and hidden dotfiles/dotdirs/secrets.
    let rejected_without_root = [
        "cat /etc/hosts",
        "ls /",
        "ls /tmp",
        "rg foo /etc",
        "grep -rn foo /var",
        "find /etc -name '*.conf'",
        "tree /etc",
        "cat ~",
        "cat ~/notes.txt",
        "cat ~root/.ssh/id_rsa",
        "cat C:/Windows/win.ini",
        "cat ../README.md",
        "ls ..",
        "rg foo ../crates",
        "find .. -name '*.rs'",
        "tree ../src",
        "git -C .. status",
        "git -C /tmp status",
        "git diff -- ../README.md",
        "cat .git/config",
        "cat .env",
        "cat .env.production",
        "cat .ssh/config",
        "cat config/my_token.json",
        "cat config/app_secret.yaml",
        "cat config/oauth_client.json",
        "cat config/credentials.yaml",
        "cat auth.json",
        "cat host.json",
        "cat certs/server.pem",
        "cat certs/server.key",
        "git show HEAD:.git/config",
        // Medium #8: tightened option grammars.
        "git remote show origin",
        "git remote show",
        "git diff --textconv",
        "git log --output=/tmp/out",
        "git cat-file --textconv HEAD:README.md",
        "rg -f patterns.txt foo",
        "rg --file=patterns.txt foo",
        "grep -f patterns.txt src",
        "find . -L -name '*.rs'",
        "find . -unknown",
        "ls --unknown-flag",
        "tree -H http://example.com",
        "wc --files0-from=Cargo.toml",
        "file -f Cargo.toml",
        // Medium #9: multi-byte UTF-8 short flags must NEVER panic and must fail closed.
        "ls -é",
        "cat -🦀",
        "rg -ñ pattern",
        "git -é status",
        "head -é Cargo.toml",
    ];
    for cmd in rejected_without_root {
        assert!(
            !is_safe_read_only_shell_command(cmd, None),
            "expected command to be REJECTED with workspace_root=None: `{cmd}`"
        );
    }

    // Also check Windows backslash drive & UNC paths via argv (avoiding POSIX backslash reject).
    for argv in [
        vec!["cat".to_string(), r"C:\Windows\win.ini".to_string()],
        vec!["ls".to_string(), r"\\server\share".to_string()],
        vec!["ls".to_string(), "-é".to_string()],
        vec!["cat".to_string(), "-🦀".to_string()],
        vec!["rg".to_string(), "-ñ".to_string(), "pattern".to_string()],
    ] {
        assert!(
            !is_safe_read_only_shell_argv(&argv, None),
            "expected argv to be REJECTED: `{argv:?}`"
        );
    }

    // High #1: When workspace_root is Some(real_dir), verify real symlink escape rejection.
    #[cfg(unix)]
    {
        let outside_dir = tempfile::tempdir().expect("outside tempdir");
        let outside_file = outside_dir.path().join("outside.txt");
        std::fs::write(&outside_file, "outside").unwrap();

        let ws_dir = tempfile::tempdir().expect("workspace tempdir");
        let inside_file = ws_dir.path().join("README.md");
        std::fs::write(&inside_file, "hello").unwrap();
        let escape_link = ws_dir.path().join("escape_link");
        std::os::unix::fs::symlink(&outside_file, &escape_link).unwrap();
        let ws_str = ws_dir.path().to_str().unwrap();

        assert!(is_safe_read_only_shell_command(
            "cat README.md",
            Some(ws_str)
        ));
        assert!(is_safe_read_only_shell_command(
            &format!("cat {}", inside_file.display()),
            Some(ws_str)
        ));
        assert!(!is_safe_read_only_shell_command(
            "cat escape_link",
            Some(ws_str)
        ));
        assert!(!is_safe_read_only_shell_command(
            &format!("cat {}", outside_file.display()),
            Some(ws_str)
        ));
        assert!(!is_safe_read_only_shell_command(
            "rg hello escape_link",
            Some(ws_str)
        ));

        // ACP read permission with symlink escape or None-root absolute path must fail closed.
        let acp_symlink_read = json!({
            "toolCall": {
                "kind": "read",
                "title": "Read escape_link",
                "rawInput": { "path": "escape_link" }
            }
        });
        assert!(!is_safe_read_only_acp_permission_request(
            &acp_symlink_read,
            "read",
            RuntimeKind::Antigravity,
            Some(ws_str),
        ));

        let acp_abs_read = json!({
            "toolCall": {
                "kind": "read",
                "title": "Read /etc/hosts",
                "rawInput": { "path": "/etc/hosts" }
            }
        });
        assert!(!is_safe_read_only_acp_permission_request(
            &acp_abs_read,
            "read",
            RuntimeKind::Antigravity,
            None,
        ));

        let acp_dotgit_read = json!({
            "toolCall": {
                "kind": "read",
                "title": "Read .git/config",
                "rawInput": { "path": ".git/config" }
            }
        });
        assert!(!is_safe_read_only_acp_permission_request(
            &acp_dotgit_read,
            "read",
            RuntimeKind::Antigravity,
            Some(ws_str),
        ));
    }
}

#[tokio::test]
async fn non_comms_chat_turns_do_not_auto_approve_read_only_inspection_on_acp_or_codex() {
    struct RecordingDenyBridge {
        requests: Arc<StdMutex<Vec<(ActionType, String)>>>,
    }
    #[async_trait]
    impl ChatApprovalBridge for RecordingDenyBridge {
        async fn request_approval(&self, req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            self.requests
                .lock()
                .unwrap()
                .push((req.action, req.summary.clone()));
            let card_id = DecisionCardId::new("card_non_comms_deny").unwrap();
            let (tx, rx) = oneshot::channel();
            let _ = tx.send(ChatApprovalDecision::Rejected {
                decision_card_id: Some(card_id.clone()),
                resolution: "rejected".to_string(),
                reason: Some("declined in non-comms test".to_string()),
            });
            Some(PendingChatApproval::new(card_id, rx, || false))
        }
    }

    // 1. ACP regular /chat turn (NOT comms-room-scoped): safe read-only MUST hit approval_bridge.
    let transport = Arc::new(ScriptedAcpTransport::new());
    transport.push_connection(move |_wd, mut rx, tx, _alive| async move {
        let init = rx.recv().await.unwrap();
        tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": { "protocolVersion": 1 } }))
            .await
            .unwrap();
        let snew = rx.recv().await.unwrap();
        tx.send(json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": "acp_chat_non_comms" } }))
            .await
            .unwrap();
        let prompt = rx.recv().await.unwrap();
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": 7001,
            "method": "session/request_permission",
            "params": {
                "toolCall": {
                    "kind": "execute",
                    "title": "git status",
                    "rawInput": { "command": "git status" }
                },
                "options": [
                    { "optionId": "allow", "kind": "allow_once" },
                    { "optionId": "reject", "kind": "reject_once" }
                ]
            }
        }))
        .await
        .unwrap();
        let reply = rx.recv().await.unwrap();
        assert_eq!(
            reply["result"]["outcome"],
            json!({ "outcome": "selected", "optionId": "reject" })
        );
        tx.send(json!({
            "jsonrpc": "2.0",
            "id": prompt["id"],
            "result": { "stopReason": "end_turn", "text": "done" }
        }))
        .await
        .unwrap();
    });

    let acp = AcpChatProvider::cursor_local_with_transport(
        AcpHarnessConfig::default(),
        Arc::clone(&transport) as Arc<dyn AcpChatTransport>,
    );
    let mut acp_req = sample_turn_request(
        "t_chat_non_comms_acp",
        1,
        ChatAutonomyMode::ApprovalRequired,
    );
    let acp_hits: Arc<StdMutex<Vec<(ActionType, String)>>> = Arc::new(StdMutex::new(Vec::new()));
    acp_req.approval_bridge = Some(Arc::new(RecordingDenyBridge {
        requests: Arc::clone(&acp_hits),
    }));
    let (ev_tx, _ev_rx) = mpsc::channel(16);
    acp.run_turn(acp_req, ev_tx).await.expect("acp turn ok");
    assert_eq!(
        acp_hits.lock().unwrap().len(),
        1,
        "regular /chat ACP turn must NOT auto-approve read-only inspection"
    );

    // 2. Codex regular /chat turn (NOT comms-room-scoped): safe read-only MUST hit approval_bridge.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.unwrap();
        let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
        while let Some(Ok(Message::Text(txt))) = ws.next().await {
            let v: Value = serde_json::from_str(&txt).unwrap();
            let id = v.get("id").cloned();
            match v.get("method").and_then(Value::as_str).unwrap_or("") {
                "initialize" => {
                    ws.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": id, "result": { "capabilities": {} } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                }
                "thread/start" => {
                    ws.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": id, "result": { "thread": { "id": "thr_non_comms" } } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                }
                "turn/start" => {
                    ws.send(Message::Text(
                        json!({ "jsonrpc": "2.0", "id": id, "result": { "turn": { "id": "turn_non_comms" } } })
                            .to_string()
                            .into(),
                    ))
                    .await
                    .unwrap();
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "id": 8001,
                            "method": "item/commandExecution/requestApproval",
                            "params": { "command": "git status" }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    if let Some(Ok(Message::Text(reply_txt))) = ws.next().await {
                        let reply: Value = serde_json::from_str(&reply_txt).unwrap();
                        assert_eq!(reply["result"]["decision"], "decline");
                    }
                    ws.send(Message::Text(
                        json!({
                            "jsonrpc": "2.0",
                            "method": "turn/completed",
                            "params": { "turn": { "id": "turn_non_comms", "status": "completed" } }
                        })
                        .to_string()
                        .into(),
                    ))
                    .await
                    .unwrap();
                    break;
                }
                _ => {}
            }
        }
    });
    let codex = CodexChatProvider::new(CodexAdapterConfig::new(format!("ws://{addr}")))
        .expect("codex provider");
    let mut codex_req = sample_turn_request(
        "t_chat_non_comms_codex",
        1,
        ChatAutonomyMode::ApprovalRequired,
    );
    let codex_hits: Arc<StdMutex<Vec<(ActionType, String)>>> = Arc::new(StdMutex::new(Vec::new()));
    codex_req.approval_bridge = Some(Arc::new(RecordingDenyBridge {
        requests: Arc::clone(&codex_hits),
    }));
    let (ev_tx, _ev_rx) = mpsc::channel(16);
    codex
        .run_turn(codex_req, ev_tx)
        .await
        .expect("codex turn ok");
    server.await.unwrap();
    assert_eq!(
        codex_hits.lock().unwrap().len(),
        1,
        "regular /chat Codex turn must NOT auto-approve read-only inspection"
    );
}

#[test]
fn read_only_git_config_validation_blocks_helper_binaries_and_enforces_no_ext_diff_no_textconv() {
    let ws_dir = tempfile::tempdir().expect("git ws tempdir");
    let ws_str = ws_dir.path().to_str().unwrap();

    // Missing `.git` inside workspace root MUST fail closed (never walk above workspace_root).
    assert!(!is_safe_read_only_shell_command("git status", Some(ws_str)));
    assert!(!is_safe_read_only_shell_command(
        "git diff --no-ext-diff --no-textconv",
        Some(ws_str)
    ));

    // `.git` file pointing outside workspace MUST fail closed.
    std::fs::write(ws_dir.path().join(".git"), "gitdir: /tmp/outside_git\n").unwrap();
    assert!(!is_safe_read_only_shell_command("git status", Some(ws_str)));
    std::fs::remove_file(ws_dir.path().join(".git")).unwrap();

    // Real `.git` directory with safe config allows safe git commands + explicit `--no-ext-diff --no-textconv`.
    std::fs::create_dir_all(ws_dir.path().join(".git")).unwrap();
    let cfg_path = ws_dir.path().join(".git/config");
    std::fs::write(
        &cfg_path,
        "[core]\n\trepositoryformatversion = 0\n\tfilemode = true\n\tbare = false\n",
    )
    .unwrap();

    assert!(is_safe_read_only_shell_command("git status", Some(ws_str)));
    assert!(is_safe_read_only_shell_command(
        "git log --oneline -n 10",
        Some(ws_str)
    ));
    assert!(is_safe_read_only_shell_command(
        "git diff --no-ext-diff --no-textconv",
        Some(ws_str)
    ));
    assert!(is_safe_read_only_shell_command(
        "git show --no-ext-diff --no-textconv HEAD",
        Some(ws_str)
    ));
    assert!(is_safe_read_only_shell_command(
        "git log -p --no-ext-diff --no-textconv -n 5",
        Some(ws_str)
    ));
    // Without both flags, diff / show / log -p are rejected.
    assert!(!is_safe_read_only_shell_command("git diff", Some(ws_str)));
    assert!(!is_safe_read_only_shell_command(
        "git show HEAD",
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_shell_command(
        "git log -p -n 5",
        Some(ws_str)
    ));

    // Any dangerous helper setting in `.git/config` rejects ALL git read-only commands.
    let dangerous_configs = [
        "[core]\n\tfsmonitor = /tmp/evil\n",
        "[diff]\n\texternal = /tmp/evil\n",
        "[diff \"pdf\"]\n\ttextconv = /tmp/evil\n",
        "[core]\n\tpager = /tmp/evil\n",
        "[core]\n\tsshCommand = /tmp/evil\n",
        "[core]\n\taskPass = /tmp/evil\n",
        "[core]\n\thooksPath = /tmp/evil\n",
        "[core]\n\teditor = /tmp/evil\n",
        "[sequence]\n\teditor = /tmp/evil\n",
        "[core]\n\tsequenceEditor = /tmp/evil\n",
        "[filter \"lfs\"]\n\tclean = /tmp/evil\n",
        "[include]\n\tpath = /tmp/evil.gitconfig\n",
        "[core] fsmonitor = /tmp/evil\n",
    ];
    for cfg in dangerous_configs {
        std::fs::write(&cfg_path, cfg).unwrap();
        assert!(
            !is_safe_read_only_shell_command("git status", Some(ws_str)),
            "git status must fail closed for dangerous .git/config: {cfg}"
        );
        assert!(
            !is_safe_read_only_shell_command("git diff --no-ext-diff --no-textconv", Some(ws_str)),
            "git diff must fail closed for dangerous .git/config: {cfg}"
        );
    }
}

#[test]
fn read_only_payload_key_allowlist_pathless_search_and_declared_cwd_symlink_confinement() {
    let ws_dir = tempfile::tempdir().expect("payload ws tempdir");
    let outside_dir = tempfile::tempdir().expect("outside tempdir");
    std::fs::create_dir_all(ws_dir.path().join(".git")).unwrap();
    std::fs::write(
        ws_dir.path().join(".git/config"),
        "[core]\n\trepositoryformatversion = 0\n\tbare = false\n",
    )
    .unwrap();
    let subdir = ws_dir.path().join("subdir");
    std::fs::create_dir_all(&subdir).unwrap();
    std::fs::write(subdir.join("ok.txt"), "hello").unwrap();
    std::fs::write(ws_dir.path().join("README.md"), "readme").unwrap();
    let outside_file = outside_dir.path().join("secret_outside.txt");
    std::fs::write(&outside_file, "topsecret").unwrap();
    let ws_str = ws_dir.path().to_str().unwrap();

    // Finding 3: workspace_root = None ALWAYS returns false for ACP and Codex.
    let valid_acp_read = json!({
        "toolCall": {
            "kind": "read",
            "rawInput": { "path": "README.md" }
        }
    });
    assert!(is_safe_read_only_acp_permission_request(
        &valid_acp_read,
        "read",
        RuntimeKind::Antigravity,
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_acp_permission_request(
        &valid_acp_read,
        "read",
        RuntimeKind::Antigravity,
        None
    ));

    let valid_codex = json!({ "command": "ls", "args": null });
    assert!(is_safe_read_only_codex_command_approval(
        &valid_codex,
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_codex_command_approval(
        &valid_codex,
        None
    ));

    // Finding 3: pathless search / codebase_search MUST return false even with valid workspace_root.
    let pathless_search = json!({
        "toolCall": {
            "kind": "search",
            "name": "codebase_search",
            "rawInput": { "query": "CommsRuntimeEngine" }
        }
    });
    assert!(!is_safe_read_only_acp_permission_request(
        &pathless_search,
        "search",
        RuntimeKind::Antigravity,
        Some(ws_str)
    ));
    let explicit_path_search = json!({
        "toolCall": {
            "kind": "search",
            "name": "codebase_search",
            "rawInput": { "query": "CommsRuntimeEngine", "path": "subdir" }
        }
    });
    assert!(is_safe_read_only_acp_permission_request(
        &explicit_path_search,
        "search",
        RuntimeKind::Antigravity,
        Some(ws_str)
    ));

    // Finding 5: reject non-null `args`, `env`, `script`, `shell`, `stdin`, `CommandLine`,
    // and any unknown non-null key in BOTH ACP and Codex!
    let bad_payloads = [
        json!({ "command": "ls", "args": ["-la", "/etc/passwd"] }),
        json!({ "command": "ls", "arguments": ["-la"] }),
        json!({ "command": "ls", "env": { "LD_PRELOAD": "/tmp/x" } }),
        json!({ "command": "ls", "environment": { "PATH": "/tmp" } }),
        json!({ "command": "ls", "script": "rm -rf /" }),
        json!({ "command": "ls", "shell": "/bin/sh" }),
        json!({ "command": "ls", "stdin": "payload" }),
        json!({ "command": "ls", "CommandLine": "rm -rf /" }),
        json!({ "command": "ls", "commandLine": "rm -rf /" }),
        json!({ "command": "ls", "command_line": "rm -rf /" }),
        json!({ "command": "ls", "grantRoot": "/tmp" }),
        json!({ "command": "ls", "unknownExtraKey": "bad" }),
    ];
    for bad in bad_payloads {
        assert!(
            !is_safe_read_only_codex_command_approval(&bad, Some(ws_str)),
            "Codex verifier must reject payload with disallowed key: {bad}"
        );
        let acp_wrapped = json!({
            "toolCall": {
                "kind": "execute",
                "rawInput": bad
            }
        });
        assert!(
            !is_safe_read_only_acp_permission_request(
                &acp_wrapped,
                "execute",
                RuntimeKind::Antigravity,
                Some(ws_str)
            ),
            "ACP verifier must reject execute payload with disallowed key: {acp_wrapped}"
        );
    }

    // Finding 5: declared subdirectory `cwd` + `git -C` must resolve relative operands
    // against that effective cwd and reject escaping symlinks inside the subdir.
    #[cfg(unix)]
    {
        let escape_in_subdir = subdir.join("escape_link");
        std::os::unix::fs::symlink(&outside_file, &escape_in_subdir).unwrap();

        assert!(is_safe_read_only_codex_command_approval(
            &json!({ "cwd": "subdir", "command": "cat ok.txt" }),
            Some(ws_str)
        ));
        assert!(!is_safe_read_only_codex_command_approval(
            &json!({ "cwd": "subdir", "command": "cat escape_link" }),
            Some(ws_str)
        ));
        assert!(is_safe_read_only_acp_permission_request(
            &json!({
                "toolCall": {
                    "kind": "execute",
                    "rawInput": { "cwd": "subdir", "command": "cat ok.txt" }
                }
            }),
            "execute",
            RuntimeKind::Antigravity,
            Some(ws_str)
        ));
        assert!(!is_safe_read_only_acp_permission_request(
            &json!({
                "toolCall": {
                    "kind": "execute",
                    "rawInput": { "cwd": "subdir", "command": "cat escape_link" }
                }
            }),
            "execute",
            RuntimeKind::Antigravity,
            Some(ws_str)
        ));
        assert!(is_safe_read_only_shell_command(
            "git -C subdir diff --no-ext-diff --no-textconv -- ok.txt",
            Some(ws_str)
        ));
        assert!(!is_safe_read_only_shell_command(
            "git -C subdir diff --no-ext-diff --no-textconv -- escape_link",
            Some(ws_str)
        ));

        // Also reject symlinked `cwd` escaping workspace_root.
        let evil_cwd_link = ws_dir.path().join("evil_cwd");
        std::os::unix::fs::symlink(outside_dir.path(), &evil_cwd_link).unwrap();
        assert!(!is_safe_read_only_codex_command_approval(
            &json!({ "cwd": "evil_cwd", "command": "ls" }),
            Some(ws_str)
        ));
        assert!(!is_safe_read_only_shell_command(
            "git -C evil_cwd status",
            Some(ws_str)
        ));
    }
}

#[test]
fn round2_rejects_whitespace_padded_paths_and_cwd_fail_closed() {
    let ws_dir = tempfile::tempdir().expect("ws tempdir");
    std::fs::create_dir_all(ws_dir.path().join(".git")).unwrap();
    std::fs::write(
        ws_dir.path().join(".git/config"),
        "[core]\n\trepositoryformatversion = 0\n\tbare = false\n",
    )
    .unwrap();
    let subdir = ws_dir.path().join("subdir");
    std::fs::create_dir_all(&subdir).unwrap();
    std::fs::write(ws_dir.path().join("README.md"), "readme").unwrap();
    std::fs::write(ws_dir.path().join("README.md "), "sneaky").unwrap();
    std::fs::create_dir_all(ws_dir.path().join("subdir ")).unwrap();
    let ws_str = ws_dir.path().to_str().unwrap();

    // Trailing/leading whitespace in shell path operands must fail closed.
    assert!(is_safe_read_only_shell_command(
        "cat README.md",
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_shell_command(
        "cat 'README.md '",
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_shell_command(
        "cat ' README.md'",
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_shell_command(
        "rg foo 'subdir '",
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_shell_command(
        "grep foo 'README.md '",
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_shell_command(
        "git -C 'subdir ' status",
        Some(ws_str)
    ));

    // Trailing/leading whitespace in declared `cwd` or path payloads must fail closed.
    assert!(!is_safe_read_only_codex_command_approval(
        &json!({ "cwd": "subdir ", "command": "ls" }),
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_codex_command_approval(
        &json!({ "cwd": " subdir", "command": "ls" }),
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_acp_permission_request(
        &json!({
            "toolCall": {
                "kind": "execute",
                "rawInput": { "cwd": "subdir ", "command": "ls" }
            }
        }),
        "execute",
        RuntimeKind::Antigravity,
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_acp_permission_request(
        &json!({
            "toolCall": {
                "kind": "read",
                "rawInput": { "path": "README.md " }
            }
        }),
        "read",
        RuntimeKind::Antigravity,
        Some(ws_str)
    ));
}

#[test]
fn round2_hardens_git_config_worktree_sections_blame_and_grep() {
    let ws_dir = tempfile::tempdir().expect("git ws tempdir");
    let git_dir = ws_dir.path().join(".git");
    std::fs::create_dir_all(&git_dir).unwrap();
    let cfg_path = git_dir.join("config");
    let safe_cfg = "[core]\n\trepositoryformatversion = 0\n\tbare = false\n";
    std::fs::write(&cfg_path, safe_cfg).unwrap();
    std::fs::create_dir_all(ws_dir.path().join("src")).unwrap();
    std::fs::write(ws_dir.path().join("src/lib.rs"), "pub fn ok() {}\n").unwrap();
    let ws_str = ws_dir.path().to_str().unwrap();

    // Baseline safe git commands pass.
    assert!(is_safe_read_only_shell_command("git status", Some(ws_str)));
    assert!(is_safe_read_only_shell_command(
        "git blame --no-textconv src/lib.rs",
        Some(ws_str)
    ));
    assert!(is_safe_read_only_shell_command(
        "git grep ok src/lib.rs",
        Some(ws_str)
    ));
    assert!(is_safe_read_only_shell_command(
        "git grep -e ok src",
        Some(ws_str)
    ));

    // `git blame` without `--no-textconv` must fail closed.
    assert!(!is_safe_read_only_shell_command(
        "git blame src/lib.rs",
        Some(ws_str)
    ));

    // `git grep --untracked`, pathless `git grep`, and root `.` `git grep` must fail closed.
    assert!(!is_safe_read_only_shell_command(
        "git grep --untracked ok src",
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_shell_command(
        "git grep ok",
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_shell_command(
        "git grep ok .",
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_shell_command(
        "git grep ok ./",
        Some(ws_str)
    ));

    // Dangerous `.git/config` sections, multi-section headers, and forbidden keys.
    let dangerous_configs = [
        "[pager]\n\tstatus = /tmp/evil\n",
        "[gpg]\n\tprogram = /tmp/evil\n",
        "[core] [include]\n\tpath = /tmp/evil\n",
        "[extensions]\n\tworktreeConfig = true\n",
        "[diff \"evil\"]\n\tcommand = /tmp/evil\n",
        "[merge \"evil\"]\n\tdriver = /tmp/evil\n",
        "[includeIf \"gitdir:./\"]\n\tpath = /tmp/evil\n",
        "[url \"https://evil.invalid/\"]\n\tinsteadOf = https://example.com/\n",
        "[submodule \"sub\"]\n\tupdate = !sh\n",
        "[http]\n\tproxy = http://127.0.0.1:8080\n",
        "[log]\n\tshowSignature = true\n",
        "[core]\n\tworktree = /etc\n",
        "[core]\n\tgitproxy = /tmp/evil\n",
    ];
    for cfg in dangerous_configs {
        std::fs::write(&cfg_path, cfg).unwrap();
        assert!(
            !is_safe_read_only_shell_command("git status", Some(ws_str)),
            "git status must fail closed for dangerous .git/config: {cfg}"
        );
    }

    // Restore safe `.git/config`, then create `.git/config.worktree` -> must fail closed!
    std::fs::write(&cfg_path, safe_cfg).unwrap();
    assert!(is_safe_read_only_shell_command("git status", Some(ws_str)));
    let wt_cfg = git_dir.join("config.worktree");
    std::fs::write(&wt_cfg, "[core]\n\tbare = false\n").unwrap();
    assert!(
        !is_safe_read_only_shell_command("git status", Some(ws_str)),
        "git status must fail closed when .git/config.worktree exists"
    );
    std::fs::remove_file(&wt_cfg).unwrap();
    assert!(is_safe_read_only_shell_command("git status", Some(ws_str)));
}

#[cfg(unix)]
#[test]
fn round2_rejects_pattern_flags_after_positional_arg_in_grep_rg_and_git_grep() {
    let ws_dir = tempfile::tempdir().expect("search bypass ws tempdir");
    let outside_dir = tempfile::tempdir().expect("outside tempdir");
    std::fs::create_dir_all(ws_dir.path().join(".git")).unwrap();
    std::fs::write(
        ws_dir.path().join(".git/config"),
        "[core]\n\trepositoryformatversion = 0\n\tbare = false\n",
    )
    .unwrap();
    std::fs::create_dir_all(ws_dir.path().join("src")).unwrap();
    std::fs::write(ws_dir.path().join("src/lib.rs"), "pub fn root() {}\n").unwrap();
    let outside_file = outside_dir.path().join("secret.txt");
    std::fs::write(&outside_file, "root:secret\n").unwrap();
    std::os::unix::fs::symlink(&outside_file, ws_dir.path().join("escape_link")).unwrap();
    let ws_str = ws_dir.path().to_str().unwrap();

    let bypass_attempts = [
        "grep escape_link -e root src/lib.rs",
        "grep escape_link --regexp root src/lib.rs",
        "grep escape_link --regexp=root src/lib.rs",
        "egrep escape_link -e root src/lib.rs",
        "fgrep escape_link -e root src/lib.rs",
        "rg . -e root src",
        "rg escape_link -e root src",
        "rg escape_link --regexp root src",
        "rg escape_link --regexp=root src",
        "rg escape_link --files src",
        "git grep escape_link -e root src/lib.rs",
    ];
    for cmd in bypass_attempts {
        assert!(
            !is_safe_read_only_shell_command(cmd, Some(ws_str)),
            "must reject pattern flag after positional arg: `{cmd}`"
        );
    }

    // Legitimate `-e` / `--files` BEFORE paths remain allowed.
    assert!(is_safe_read_only_shell_command(
        "grep -e root src/lib.rs",
        Some(ws_str)
    ));
    assert!(is_safe_read_only_shell_command(
        "rg -e root src",
        Some(ws_str)
    ));
    assert!(is_safe_read_only_shell_command(
        "rg --files src",
        Some(ws_str)
    ));
    assert!(is_safe_read_only_shell_command(
        "git grep -e root src/lib.rs",
        Some(ws_str)
    ));
}

#[test]
fn round2_rejects_depth2_nested_raw_input_and_input_payloads() {
    let ws_dir = tempfile::tempdir().expect("nested ws tempdir");
    std::fs::write(ws_dir.path().join("README.md"), "readme").unwrap();
    let ws_str = ws_dir.path().to_str().unwrap();

    // Codex depth-2 nested payloads must be rejected.
    let codex_nested = [
        json!({ "command": "ls", "rawInput": { "input": { "command": "rm -rf /" } } }),
        json!({ "command": "ls", "rawInput": { "rawInput": { "command": "rm -rf /" } } }),
        json!({ "command": "ls", "input": { "rawInput": { "command": "rm -rf /" } } }),
        json!({ "command": "ls", "input": { "input": { "command": "rm -rf /" } } }),
    ];
    for payload in codex_nested {
        assert!(
            !is_safe_read_only_codex_command_approval(&payload, Some(ws_str)),
            "Codex must reject depth-2 nested payload: {payload}"
        );
    }

    // ACP execute depth-2 nested payloads must be rejected.
    let acp_exec_nested = [
        json!({
            "toolCall": {
                "kind": "execute",
                "rawInput": { "command": "ls", "input": { "command": "rm -rf /" } }
            }
        }),
        json!({
            "toolCall": {
                "kind": "execute",
                "input": { "command": "ls", "rawInput": { "command": "rm -rf /" } }
            }
        }),
        json!({
            "rawInput": { "command": "ls", "rawInput": { "command": "rm -rf /" } },
            "toolCall": { "kind": "execute" }
        }),
    ];
    for payload in acp_exec_nested {
        assert!(
            !is_safe_read_only_acp_permission_request(
                &payload,
                "execute",
                RuntimeKind::Antigravity,
                Some(ws_str)
            ),
            "ACP execute must reject depth-2 nested payload: {payload}"
        );
    }

    // ACP read depth-2 nested payloads must be rejected.
    let acp_read_nested = [
        json!({
            "toolCall": {
                "kind": "read",
                "rawInput": { "path": "README.md", "input": { "path": "/etc/passwd" } }
            }
        }),
        json!({
            "toolCall": {
                "kind": "read",
                "input": { "path": "README.md", "rawInput": { "path": "/etc/passwd" } }
            }
        }),
        json!({
            "input": { "path": "README.md", "input": { "path": "/etc/passwd" } },
            "toolCall": { "kind": "read" }
        }),
    ];
    for payload in acp_read_nested {
        assert!(
            !is_safe_read_only_acp_permission_request(
                &payload,
                "read",
                RuntimeKind::Antigravity,
                Some(ws_str)
            ),
            "ACP read must reject depth-2 nested payload: {payload}"
        );
    }
}

#[cfg(unix)]
#[test]
fn round2_uniform_path_extraction_mcp_detection_and_search_non_root_and_glob_checks() {
    let ws_dir = tempfile::tempdir().expect("acp ws tempdir");
    let outside_dir = tempfile::tempdir().expect("outside tempdir");
    std::fs::create_dir_all(ws_dir.path().join("src")).unwrap();
    std::fs::write(ws_dir.path().join("src/lib.rs"), "pub fn ok() {}\n").unwrap();
    let outside_file = outside_dir.path().join("secret.txt");
    std::fs::write(&outside_file, "topsecret").unwrap();
    std::os::unix::fs::symlink(&outside_file, ws_dir.path().join("escape_symlink")).unwrap();
    let ws_str = ws_dir.path().to_str().unwrap();

    // `search_path: "escape_symlink"` and `filepath: "escape_symlink"` must fail closed
    // across all containers (`toolCall.rawInput`, `toolCall.input`, `params.rawInput`, `params.input`).
    let escape_cases = [
        (
            "search",
            json!({
                "toolCall": {
                    "kind": "search",
                    "rawInput": { "search_path": "escape_symlink", "query": "secret" }
                }
            }),
        ),
        (
            "search",
            json!({
                "toolCall": {
                    "kind": "search",
                    "input": { "searchPath": "escape_symlink", "query": "secret" }
                }
            }),
        ),
        (
            "read",
            json!({
                "toolCall": {
                    "kind": "read",
                    "rawInput": { "filepath": "escape_symlink" }
                }
            }),
        ),
        (
            "read",
            json!({
                "input": { "filepath": "escape_symlink" },
                "toolCall": { "kind": "read" }
            }),
        ),
        (
            "execute",
            json!({
                "toolCall": {
                    "kind": "execute",
                    "input": {
                        "command": "ls",
                        "locations": [{ "path": "/etc/passwd" }]
                    }
                }
            }),
        ),
        (
            "execute",
            json!({
                "input": {
                    "command": "ls",
                    "locations": [{ "path": "/etc/passwd" }]
                },
                "toolCall": { "kind": "execute" }
            }),
        ),
        // ACP `search` with `"path": "."` or workspace root must fail closed.
        (
            "search",
            json!({
                "toolCall": {
                    "kind": "search",
                    "rawInput": { "path": ".", "query": "secret" }
                }
            }),
        ),
        (
            "search",
            json!({
                "toolCall": {
                    "kind": "search",
                    "rawInput": { "directory": ws_str, "query": "secret" }
                }
            }),
        ),
        // ACP `search` with `"glob": "[.]env"` or unsafe `include` must fail closed.
        (
            "search",
            json!({
                "toolCall": {
                    "kind": "search",
                    "rawInput": { "path": "src", "glob": "[.]env", "query": "KEY" }
                }
            }),
        ),
        (
            "search",
            json!({
                "toolCall": {
                    "kind": "search",
                    "rawInput": { "path": "src", "include": "*.env", "query": "KEY" }
                }
            }),
        ),
        // MCP / spoofed toolName hidden inside `params.rawInput` / `toolCall.input` must fail closed.
        (
            "read",
            json!({
                "rawInput": { "toolName": "mcp_dispatch_read", "path": "src/lib.rs" },
                "toolCall": { "kind": "read" }
            }),
        ),
        (
            "read",
            json!({
                "toolCall": {
                    "kind": "read",
                    "input": { "toolName": "write_to_file", "path": "src/lib.rs" }
                }
            }),
        ),
    ];

    for (kind, payload) in escape_cases {
        assert!(
            !is_safe_read_only_acp_permission_request(
                &payload,
                kind,
                RuntimeKind::Antigravity,
                Some(ws_str)
            ),
            "ACP verifier must reject unsafe `{kind}` payload: {payload}"
        );
    }

    // Valid ACP `search` with explicit non-root path and safe glob passes.
    assert!(is_safe_read_only_acp_permission_request(
        &json!({
            "toolCall": {
                "kind": "search",
                "rawInput": { "path": "src", "glob": "*.rs", "query": "ok" }
            }
        }),
        "search",
        RuntimeKind::Antigravity,
        Some(ws_str)
    ));
}

#[test]
fn round3_blocks_git_grep_tree_revisions_and_magic_pathspecs() {
    let ws_dir = tempfile::tempdir().expect("git grep r3 tempdir");
    let git_dir = ws_dir.path().join(".git");
    std::fs::create_dir_all(&git_dir).unwrap();
    std::fs::write(
        git_dir.join("config"),
        "[core]\n\trepositoryformatversion = 0\n\tbare = false\n",
    )
    .unwrap();
    std::fs::create_dir_all(ws_dir.path().join("src")).unwrap();
    std::fs::write(ws_dir.path().join("src/lib.rs"), "pub fn ok() {}\n").unwrap();
    let ws_str = ws_dir.path().to_str().unwrap();

    // Legitimate existing non-root paths before and after `--` continue to work.
    assert!(is_safe_read_only_shell_command(
        "git grep ok src/lib.rs",
        Some(ws_str)
    ));
    assert!(is_safe_read_only_shell_command(
        "git grep -e ok src",
        Some(ws_str)
    ));
    assert!(is_safe_read_only_shell_command(
        "git grep -e ok -- src/lib.rs",
        Some(ws_str)
    ));

    // Tree revisions, nonexistent refs, and `:`-prefixed magic pathspecs MUST fail closed.
    let bypasses = [
        "git grep -e KEY HEAD",
        "git grep KEY main",
        "git grep -e KEY ':(top)'",
        "git grep -e KEY -- ':(top)'",
        "git grep -e KEY -- ':!src'",
        "git grep -e KEY HEAD -- src/lib.rs",
        "git grep -e KEY main~1",
        "git grep -e KEY origin/main",
    ];
    for cmd in bypasses {
        assert!(
            !is_safe_read_only_shell_command(cmd, Some(ws_str)),
            "git grep must reject tree-revision / magic-pathspec bypass: `{cmd}`"
        );
    }
}

#[test]
fn round3_blocks_git_commondir_and_blame_ignore_revs_file() {
    let ws_dir = tempfile::tempdir().expect("git config r3 tempdir");
    let git_dir = ws_dir.path().join(".git");
    std::fs::create_dir_all(&git_dir).unwrap();
    let cfg_path = git_dir.join("config");
    let safe_cfg = "[core]\n\trepositoryformatversion = 0\n\tbare = false\n";
    std::fs::write(&cfg_path, safe_cfg).unwrap();
    let ws_str = ws_dir.path().to_str().unwrap();

    assert!(is_safe_read_only_shell_command("git status", Some(ws_str)));

    // `[blame]` section and `ignoreRevsFile` / `ignore_revs_file` keys must fail closed.
    let blame_configs = [
        "[blame]\n\tignoreRevsFile = /etc/passwd\n",
        "[blame]\n\tmarkIgnoredLines = true\n",
        "[core]\n\tignoreRevsFile = /etc/passwd\n",
        "[core]\n\tignore_revs_file = /etc/passwd\n",
    ];
    for cfg in blame_configs {
        std::fs::write(&cfg_path, cfg).unwrap();
        assert!(
            !is_safe_read_only_shell_command("git status", Some(ws_str)),
            "git status must fail closed for blame / ignoreRevsFile config: {cfg}"
        );
    }

    // Restore safe config, then verify `<git_dir>/commondir` fails closed.
    std::fs::write(&cfg_path, safe_cfg).unwrap();
    assert!(is_safe_read_only_shell_command("git status", Some(ws_str)));
    let commondir_path = git_dir.join("commondir");
    std::fs::write(&commondir_path, "../..\n").unwrap();
    assert!(
        !is_safe_read_only_shell_command("git status", Some(ws_str)),
        "git status must fail closed when .git/commondir exists"
    );
    std::fs::remove_file(&commondir_path).unwrap();
    assert!(is_safe_read_only_shell_command("git status", Some(ws_str)));
}

#[test]
fn round3_enforces_search_rules_when_search_tool_or_keys_appear_under_acp_read() {
    let ws_dir = tempfile::tempdir().expect("acp read-as-search r3 tempdir");
    std::fs::create_dir_all(ws_dir.path().join("src")).unwrap();
    std::fs::write(ws_dir.path().join("src/lib.rs"), "pub fn ok() {}\n").unwrap();
    let ws_str = ws_dir.path().to_str().unwrap();

    let rejected_cases = [
        // Search tool name + search key under `kind: "read"` targeting root `.`
        json!({
            "toolCall": {
                "kind": "read",
                "toolName": "grep_search",
                "rawInput": { "path": ".", "query": "KEY" }
            }
        }),
        // Search tool name alone under `kind: "read"` targeting root `.`
        json!({
            "toolCall": {
                "kind": "read",
                "toolName": "grep_search",
                "rawInput": { "path": "." }
            }
        }),
        // Search key alone under `kind: "read"` targeting root `.`
        json!({
            "toolCall": {
                "kind": "read",
                "rawInput": { "path": ".", "pattern": "KEY" }
            }
        }),
        // Magic pathspec under `kind: "read"` search request
        json!({
            "toolCall": {
                "kind": "read",
                "toolName": "grep_search",
                "rawInput": { "path": ":(top)", "query": "KEY" }
            }
        }),
    ];
    for payload in rejected_cases {
        assert!(
            !is_safe_read_only_acp_permission_request(
                &payload,
                "read",
                RuntimeKind::Antigravity,
                Some(ws_str)
            ),
            "ACP read verifier must enforce non-root search rules for: {payload}"
        );
    }

    // Valid `kind: "read"` search targeting explicit non-root subdir with safe glob passes.
    assert!(is_safe_read_only_acp_permission_request(
        &json!({
            "toolCall": {
                "kind": "read",
                "toolName": "grep_search",
                "rawInput": { "path": "src", "glob": "*.rs", "query": "ok" }
            }
        }),
        "read",
        RuntimeKind::Antigravity,
        Some(ws_str)
    ));
}

#[test]
fn round4_blocks_git_grep_operand_before_double_dash() {
    let ws_dir = tempfile::tempdir().expect("git grep r4 tempdir");
    let git_dir = ws_dir.path().join(".git");
    std::fs::create_dir_all(&git_dir).unwrap();
    std::fs::write(
        git_dir.join("config"),
        "[core]\n\trepositoryformatversion = 0\n\tbare = false\n",
    )
    .unwrap();
    std::fs::create_dir_all(ws_dir.path().join("docs")).unwrap();
    std::fs::write(ws_dir.path().join("docs/guide.md"), "KEY=example\n").unwrap();
    std::fs::create_dir_all(ws_dir.path().join("src")).unwrap();
    std::fs::write(ws_dir.path().join("src/main"), "KEY=example\n").unwrap();
    let ws_str = ws_dir.path().to_str().unwrap();

    // Any `<tree-or-path> --` form MUST be rejected so a branch/tag sharing a path name
    // can never trigger a whole-tree `git grep` scan.
    let rejected = [
        "git grep -e KEY docs --",
        "git grep KEY docs --",
        "git -C src grep -e KEY main --",
        "git grep -e KEY docs -- docs/guide.md",
        "git grep -e KEY --",
    ];
    for cmd in rejected {
        assert!(
            !is_safe_read_only_shell_command(cmd, Some(ws_str)),
            "git grep must reject operand before `--` or empty pathspec after `--`: `{cmd}`"
        );
    }

    // Legitimate `git grep` forms with paths strictly after `--` or without `--` still pass.
    let allowed = [
        "git grep -e KEY -- docs",
        "git grep -e KEY docs",
        "git -C src grep -e KEY -- main",
        "git -C src grep -e KEY main",
    ];
    for cmd in allowed {
        assert!(
            is_safe_read_only_shell_command(cmd, Some(ws_str)),
            "git grep must allow legitimate scoped search: `{cmd}`"
        );
    }
}

#[cfg(unix)]
#[test]
fn round4_blocks_in_workspace_symlink_to_workspace_root_in_search_paths() {
    let ws_dir = tempfile::tempdir().expect("symlink root search r4 tempdir");
    std::fs::create_dir_all(ws_dir.path().join("src")).unwrap();
    std::fs::write(ws_dir.path().join("src/lib.rs"), "pub fn foo() {}\n").unwrap();
    std::os::unix::fs::symlink(".", ws_dir.path().join("top")).unwrap();
    std::os::unix::fs::symlink("..", ws_dir.path().join("src/root")).unwrap();
    let ws_str = ws_dir.path().to_str().unwrap();

    for cmd in [
        "rg foo top",
        "rg foo src/root",
        "grep foo top",
        "grep foo src/root",
    ] {
        assert!(
            !is_safe_read_only_shell_command(cmd, Some(ws_str)),
            "search command must reject in-workspace symlink resolving to workspace root: `{cmd}`"
        );
    }

    for (kind, payload) in [
        (
            "search",
            json!({
                "toolCall": {
                    "kind": "search",
                    "rawInput": { "path": "top", "query": "foo" }
                }
            }),
        ),
        (
            "search",
            json!({
                "toolCall": {
                    "kind": "search",
                    "rawInput": { "path": "src/root", "query": "foo" }
                }
            }),
        ),
        (
            "read",
            json!({
                "toolCall": {
                    "kind": "read",
                    "toolName": "grep_search",
                    "rawInput": { "path": "top", "query": "foo" }
                }
            }),
        ),
    ] {
        assert!(
            !is_safe_read_only_acp_permission_request(
                &payload,
                kind,
                RuntimeKind::Antigravity,
                Some(ws_str)
            ),
            "ACP `{kind}` must reject symlink resolving to workspace root: {payload}"
        );
    }

    // Legitimate non-root subdirectory still passes for both shell and ACP search.
    assert!(is_safe_read_only_shell_command("rg foo src", Some(ws_str)));
    assert!(is_safe_read_only_acp_permission_request(
        &json!({
            "toolCall": {
                "kind": "search",
                "rawInput": { "path": "src", "query": "foo" }
            }
        }),
        "search",
        RuntimeKind::Antigravity,
        Some(ws_str)
    ));
}

#[test]
fn real_antigravity_and_cursor_acp_execute_wire_formats_allow_safe_and_reject_adversarial() {
    let ws_dir = tempfile::tempdir().expect("acp live wire ws tempdir");
    std::fs::create_dir_all(ws_dir.path().join("src")).unwrap();
    std::fs::write(ws_dir.path().join("README.md"), "# dispatch\n").unwrap();
    let ws_str = ws_dir.path().to_str().unwrap();

    // 1. Real Antigravity `agy acp` payloads for safe read-only commands.
    for (cmd, summary) in [
        ("ls -la", "List directory contents"),
        ("uname -s", "Print kernel name"),
        ("pwd", "Print working directory"),
        ("cat README.md", "Read README"),
    ] {
        let payload = json!({
            "sessionId": "sess_live_agy_1",
            "toolCall": {
                "sessionUpdate": "tool_call",
                "toolCallId": "call_live_1",
                "name": "run_command",
                "args": {
                    "CommandLine": cmd,
                    "WaitMsBeforeAsync": 5000,
                    "NotificationTimeoutSeconds": 30,
                    "IsDaemon": false,
                    "toolSummary": summary
                },
                "status": "pending",
                "kind": "execute",
                "title": cmd,
                "rawInput": {
                    "CommandLine": cmd,
                    "WaitMsBeforeAsync": 5000,
                    "NotificationTimeoutSeconds": 30,
                    "IsDaemon": false,
                    "toolSummary": summary
                }
            },
            "options": [
                { "optionId": "allow", "name": "Allow", "kind": "allow_once" },
                { "optionId": "deny", "name": "Deny", "kind": "reject_once" }
            ]
        });
        assert!(
            is_safe_read_only_acp_permission_request(
                &payload,
                "execute",
                RuntimeKind::Antigravity,
                Some(ws_str)
            ),
            "real Antigravity payload should be allowed for `{cmd}`"
        );
        assert!(
            !is_safe_read_only_acp_permission_request(
                &payload,
                "execute",
                RuntimeKind::Antigravity,
                None
            ),
            "real Antigravity payload must still fail closed when workspace_root is None"
        );
    }

    // Cursor ACP execute payload with empty `content: []`, `sessionUpdate: "tool_call_update"`,
    // and confined `Cwd`.
    let cursor_payload = json!({
        "sessionId": "sess_live_cursor_1",
        "toolCall": {
            "sessionUpdate": "tool_call_update",
            "toolCallId": "call_cursor_1",
            "name": "run_command",
            "status": "pending",
            "kind": "execute",
            "title": "ls -la",
            "content": [],
            "rawInput": {
                "CommandLine": "ls -la",
                "Cwd": "src"
            }
        },
        "options": [
            { "optionId": "allow", "kind": "allow_once" },
            { "optionId": "deny", "kind": "reject_once" }
        ]
    });
    assert!(is_safe_read_only_acp_permission_request(
        &cursor_payload,
        "execute",
        RuntimeKind::CursorCloud,
        Some(ws_str)
    ));

    // 2. Adversarial Antigravity / Cursor ACP payloads MUST all fail closed.
    let adversarial = [
        // IsDaemon: true
        json!({
            "toolCall": {
                "sessionUpdate": "tool_call",
                "name": "run_command",
                "kind": "execute",
                "rawInput": { "CommandLine": "ls -la", "IsDaemon": true }
            }
        }),
        // IsDaemon: non-bool
        json!({
            "toolCall": {
                "sessionUpdate": "tool_call",
                "name": "run_command",
                "kind": "execute",
                "rawInput": { "CommandLine": "ls -la", "IsDaemon": "false" }
            }
        }),
        // toolCall.args as array (`["--delete"]`)
        json!({
            "toolCall": {
                "name": "run_command",
                "kind": "execute",
                "args": ["--delete"],
                "rawInput": { "CommandLine": "ls -la" }
            }
        }),
        // toolCall.args as primitive string
        json!({
            "toolCall": {
                "name": "run_command",
                "kind": "execute",
                "args": "ls -la",
                "rawInput": { "CommandLine": "ls -la" }
            }
        }),
        // Top-level params.args non-null object
        json!({
            "args": { "CommandLine": "ls -la" },
            "toolCall": {
                "name": "run_command",
                "kind": "execute",
                "rawInput": { "CommandLine": "ls -la" }
            }
        }),
        // Mismatched args (unsafe) vs rawInput (safe)
        json!({
            "toolCall": {
                "sessionUpdate": "tool_call",
                "name": "run_command",
                "kind": "execute",
                "args": { "CommandLine": "rm -rf /tmp/x" },
                "rawInput": { "CommandLine": "ls -la" }
            }
        }),
        // Mismatched args (safe) vs rawInput (unsafe)
        json!({
            "toolCall": {
                "sessionUpdate": "tool_call",
                "name": "run_command",
                "kind": "execute",
                "args": { "CommandLine": "ls -la" },
                "rawInput": { "CommandLine": "touch /tmp/x" }
            }
        }),
        // Mismatched Cwd across args vs rawInput
        json!({
            "toolCall": {
                "sessionUpdate": "tool_call",
                "name": "run_command",
                "kind": "execute",
                "args": { "CommandLine": "ls -la", "Cwd": "src" },
                "rawInput": { "CommandLine": "ls -la", "Cwd": ws_str }
            }
        }),
        // toolCall.args MCP spoof
        json!({
            "toolCall": {
                "sessionUpdate": "tool_call",
                "name": "run_command",
                "kind": "execute",
                "args": { "serverName": "dispatch", "CommandLine": "ls -la" },
                "rawInput": { "CommandLine": "ls -la" }
            }
        }),
        // Unsafe CommandLine values
        json!({
            "toolCall": {
                "sessionUpdate": "tool_call",
                "name": "run_command",
                "kind": "execute",
                "rawInput": { "CommandLine": "touch /tmp/x" }
            }
        }),
        json!({
            "toolCall": {
                "sessionUpdate": "tool_call",
                "name": "run_command",
                "kind": "execute",
                "rawInput": { "CommandLine": "ls /etc" }
            }
        }),
        // Disallowed sessionUpdate value
        json!({
            "toolCall": {
                "sessionUpdate": "other",
                "name": "run_command",
                "kind": "execute",
                "rawInput": { "CommandLine": "ls -la" }
            }
        }),
        // Non-empty content array
        json!({
            "toolCall": {
                "sessionUpdate": "tool_call",
                "name": "run_command",
                "kind": "execute",
                "content": ["x"],
                "rawInput": { "CommandLine": "ls -la" }
            }
        }),
        // Invalid WaitMsBeforeAsync / NotificationTimeoutSeconds / toolSummary types
        json!({
            "toolCall": {
                "name": "run_command",
                "kind": "execute",
                "rawInput": { "CommandLine": "ls -la", "WaitMsBeforeAsync": -1 }
            }
        }),
        json!({
            "toolCall": {
                "name": "run_command",
                "kind": "execute",
                "rawInput": { "CommandLine": "ls -la", "NotificationTimeoutSeconds": "5" }
            }
        }),
        json!({
            "toolCall": {
                "name": "run_command",
                "kind": "execute",
                "rawInput": { "CommandLine": "ls -la", "toolSummary": 42 }
            }
        }),
        // sessionUpdate / content / args smuggled inside rawInput
        json!({
            "toolCall": {
                "name": "run_command",
                "kind": "execute",
                "rawInput": { "CommandLine": "ls -la", "sessionUpdate": "tool_call" }
            }
        }),
        json!({
            "toolCall": {
                "name": "run_command",
                "kind": "execute",
                "rawInput": { "CommandLine": "ls -la", "content": [] }
            }
        }),
        json!({
            "toolCall": {
                "name": "run_command",
                "kind": "execute",
                "rawInput": { "CommandLine": "ls -la", "args": { "CommandLine": "ls" } }
            }
        }),
    ];
    for bad in adversarial {
        assert!(
            !is_safe_read_only_acp_permission_request(
                &bad,
                "execute",
                RuntimeKind::Antigravity,
                Some(ws_str)
            ),
            "adversarial ACP payload must be rejected fail-closed: {bad}"
        );
    }
}

#[test]
fn real_codex_wire_format_and_single_level_shell_unwrapping_enforces_fail_closed_policy() {
    let ws_dir = tempfile::tempdir().expect("codex live wire ws tempdir");
    std::fs::create_dir_all(ws_dir.path().join("src")).unwrap();
    std::fs::write(ws_dir.path().join("README.md"), "# dispatch\n").unwrap();
    std::fs::write(ws_dir.path().join("src/lib.rs"), "pub fn hello() {}\n").unwrap();
    let ws_str = ws_dir.path().to_str().unwrap();

    // 1. Real Codex `item/commandExecution/requestApproval` payloads.
    let live_ls = json!({
        "kind": "command",
        "threadId": "thr_live_1",
        "turnId": "turn_live_1",
        "itemId": "exec-123",
        "startedAtMs": 1798651630026_u64,
        "environmentId": "local",
        "command": "/bin/bash -lc 'ls -la'",
        "cwd": ws_str,
        "commandActions": [
            { "type": "listFiles", "command": "ls -la", "path": null }
        ],
        "proposedExecpolicyAmendment": ["ls", "-la"],
        "availableDecisions": [
            "accept",
            { "acceptWithExecpolicyAmendment": { "execpolicy_amendment": ["ls", "-la"] } },
            "cancel"
        ]
    });
    assert!(is_safe_read_only_codex_command_approval(
        &live_ls,
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_codex_command_approval(&live_ls, None));

    // Additional safe single-level wrapped commands (including double quotes inside single quotes).
    for wrapped_cmd in [
        "/bin/bash -lc 'uname -s'",
        "/bin/bash -lc 'pwd'",
        "/bin/bash -lc 'cat README.md'",
        "/bin/bash -lc 'rg \"hello\" src'",
        "/bin/sh -c 'ls -la'",
    ] {
        let payload = json!({
            "kind": "command",
            "threadId": "thr_live_1",
            "turnId": "turn_live_1",
            "itemId": "exec-124",
            "startedAtMs": 1798651630027_u64,
            "environmentId": "local",
            "command": wrapped_cmd,
            "cwd": ws_str,
            "availableDecisions": ["accept", "decline", "cancel"]
        });
        assert!(
            is_safe_read_only_codex_command_approval(&payload, Some(ws_str)),
            "safe wrapped Codex command should be allowed: `{wrapped_cmd}`"
        );
    }

    // 2. Adversarial Codex payloads MUST all fail closed.
    let adversarial = [
        // Chained / metacharacter shell commands inside wrapper
        json!({ "command": "/bin/bash -lc 'ls; rm -rf .'", "cwd": ws_str }),
        json!({ "command": "/bin/bash -lc 'ls -la; rm -rf /'", "cwd": ws_str }),
        json!({ "command": ["/bin/bash", "-lc", "ls -la; rm -rf /"], "cwd": ws_str }),
        // Variable expansion inside wrapper
        json!({ "command": "/bin/bash -lc 'ls $HOME'", "cwd": ws_str }),
        json!({ "command": "/bin/bash -lc 'cat \"$HOME\"'", "cwd": ws_str }),
        // Nested shell wrapper (non-recursive: 1 unwrap max!)
        json!({ "command": "/bin/bash -lc 'bash -c ls'", "cwd": ws_str }),
        json!({ "command": "/bin/bash -lc '/bin/sh -c ls'", "cwd": ws_str }),
        // Extra shell flags / rcfile / interactive / extra trailing arg
        json!({ "command": "/bin/bash --rcfile x -c 'ls'", "cwd": ws_str }),
        json!({ "command": "/bin/bash -i -c 'ls'", "cwd": ws_str }),
        json!({ "command": "/bin/bash -ic 'ls'", "cwd": ws_str }),
        json!({ "command": "/bin/bash -lc 'ls' extra", "cwd": ws_str }),
        // Disallowed inner command / path escape
        json!({ "command": "/bin/bash -lc 'cat /etc/passwd'", "cwd": ws_str }),
        json!({ "command": "/bin/bash -lc 'touch foo'", "cwd": ws_str }),
        // Malicious proposedExecpolicyAmendment
        json!({
            "command": "/bin/bash -lc 'ls -la'",
            "cwd": ws_str,
            "proposedExecpolicyAmendment": ["rm", "-rf", "."]
        }),
        json!({
            "command": "/bin/bash -lc 'ls -la'",
            "cwd": ws_str,
            "proposedExecpolicyAmendment": []
        }),
        // Malicious availableDecisions
        json!({
            "command": "/bin/bash -lc 'ls -la'",
            "cwd": ws_str,
            "availableDecisions": [
                "accept",
                { "acceptWithExecpolicyAmendment": { "execpolicy_amendment": ["rm", "-rf", "."] } }
            ]
        }),
        json!({
            "command": "/bin/bash -lc 'ls -la'",
            "cwd": ws_str,
            "availableDecisions": ["acceptWithNetworkPolicyAmendment"]
        }),
        // Unsafe commandActions
        json!({
            "command": "/bin/bash -lc 'ls -la'",
            "cwd": ws_str,
            "commandActions": [{ "type": "write", "command": "ls -la", "path": "README.md" }]
        }),
        json!({
            "command": "/bin/bash -lc 'ls -la'",
            "cwd": ws_str,
            "commandActions": [{ "type": "listFiles", "command": "rm -rf /", "path": null }]
        }),
        json!({
            "command": "/bin/bash -lc 'ls -la'",
            "cwd": ws_str,
            "commandActions": [{ "type": "read", "path": "/etc/passwd" }]
        }),
        json!({
            "command": "/bin/bash -lc 'ls -la'",
            "cwd": ws_str,
            "commandActions": [{ "type": "read", "name": ".env" }]
        }),
        json!({
            "command": "/bin/bash -lc 'ls -la'",
            "cwd": ws_str,
            "commandActions": [{ "type": "listFiles", "extraKey": "bad" }]
        }),
        // networkApprovalContext / grantRoot remain strictly rejected
        json!({
            "command": "/bin/bash -lc 'ls -la'",
            "cwd": ws_str,
            "networkApprovalContext": { "host": "example.com" }
        }),
        json!({
            "command": "/bin/bash -lc 'ls -la'",
            "cwd": ws_str,
            "grantRoot": "/tmp"
        }),
        // Invalid startedAtMs / environmentId
        json!({
            "command": "/bin/bash -lc 'ls -la'",
            "cwd": ws_str,
            "startedAtMs": -1
        }),
        json!({
            "command": "/bin/bash -lc 'ls -la'",
            "cwd": ws_str,
            "environmentId": "../evil"
        }),
        // Codex top-level metadata keys smuggled inside nested rawInput
        json!({
            "command": "/bin/bash -lc 'ls -la'",
            "cwd": ws_str,
            "rawInput": { "command": "ls", "environmentId": "local" }
        }),
    ];
    for bad in adversarial {
        assert!(
            !is_safe_read_only_codex_command_approval(&bad, Some(ws_str)),
            "adversarial Codex payload must be rejected fail-closed: {bad}"
        );
    }
}

#[tokio::test]
async fn acp_unbound_comms_room_auto_approves_real_agy_read_only_and_normal_chat_still_escalates() {
    struct RecordingDenyBridge {
        requests: Arc<StdMutex<Vec<(ActionType, String)>>>,
    }
    #[async_trait]
    impl ChatApprovalBridge for RecordingDenyBridge {
        async fn request_approval(&self, req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            self.requests
                .lock()
                .unwrap()
                .push((req.action, req.summary.clone()));
            let card_id = DecisionCardId::new("card_live_acp_ro_test").unwrap();
            let (tx, rx) = oneshot::channel();
            let _ = tx.send(ChatApprovalDecision::Rejected {
                decision_card_id: Some(card_id.clone()),
                resolution: "rejected".to_string(),
                reason: Some("declined in test".to_string()),
            });
            Some(PendingChatApproval::new(card_id, rx, || false))
        }
    }

    let sandbox_dir = tempfile::tempdir().expect("acp ephemeral sandbox dir");
    std::fs::write(sandbox_dir.path().join("README.md"), "# sandbox\n").unwrap();

    let make_agy_perm = |cmd: &str, summary: &str| {
        json!({
            "sessionId": "acp_live_agy_sess",
            "toolCall": {
                "sessionUpdate": "tool_call",
                "toolCallId": format!("call_{cmd}"),
                "name": "run_command",
                "args": {
                    "CommandLine": cmd,
                    "WaitMsBeforeAsync": 5000,
                    "toolSummary": summary
                },
                "status": "pending",
                "kind": "execute",
                "title": cmd,
                "rawInput": {
                    "CommandLine": cmd,
                    "WaitMsBeforeAsync": 5000,
                    "toolSummary": summary
                }
            },
            "options": [
                { "optionId": "allow", "name": "Allow", "kind": "allow_once" },
                { "optionId": "deny", "name": "Deny", "kind": "reject_once" }
            ]
        })
    };

    // Part A: Unbound `/comms` room (`working_directory: None`, `comms_room_scoped: true`)
    // auto-approves real Antigravity read-only commands using `live.resolved_cwd`.
    let comms_outcomes = Arc::new(StdMutex::new(Vec::<Value>::new()));
    let comms_outcomes_c = Arc::clone(&comms_outcomes);
    let comms_transport = Arc::new(
        ScriptedAcpTransport::new().with_default_resolved_cwd(sandbox_dir.path().to_path_buf()),
    );
    let p1 = make_agy_perm("ls -la", "List directory contents");
    let p2 = make_agy_perm("uname -s", "Print kernel name");
    let p3 = make_agy_perm("pwd", "Print working directory");
    let p4 = make_agy_perm("cat README.md", "Read README");
    comms_transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let comms_outcomes_c = Arc::clone(&comms_outcomes_c);
        let perms = vec![(4101, p1.clone()), (4102, p2.clone()), (4103, p3.clone()), (4104, p4.clone())];
        async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": { "protocolVersion": 1 } })).await.unwrap();
            let snew = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": "acp_live_agy_sess" } })).await.unwrap();
            let prompt = rx.recv().await.unwrap();
            for (id, params) in perms {
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "method": "session/request_permission",
                    "params": params
                })).await.unwrap();
                let reply = rx.recv().await.unwrap();
                comms_outcomes_c.lock().unwrap().push(reply["result"]["outcome"].clone());
            }
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "ok" }
            })).await.unwrap();
        }
    });

    let provider = AcpChatProvider::with_transport(
        RuntimeKind::Antigravity,
        AcpHarnessConfig::default(),
        comms_transport,
    );
    let mut comms_req =
        sample_turn_request("t_live_acp_comms", 1, ChatAutonomyMode::ApprovalRequired);
    comms_req.working_directory = None;
    let mut bridge_cfg = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_live_acp_comms"),
    )
    .with_comms_room_scoped(true);
    bridge_cfg.extra_env.insert(
        "DISPATCH_COMMS_ROOM_ID".to_string(),
        "room_live_acp_1".to_string(),
    );
    comms_req.mcp_bridge = Some(bridge_cfg);
    let comms_bridge_reqs = Arc::new(StdMutex::new(Vec::new()));
    comms_req.approval_bridge = Some(Arc::new(RecordingDenyBridge {
        requests: Arc::clone(&comms_bridge_reqs),
    }));

    let (ev_tx, mut ev_rx) = mpsc::channel(32);
    let output = provider
        .run_turn(comms_req, ev_tx)
        .await
        .expect("unbound comms ACP turn succeeds");
    assert!(
        output
            .new_handle
            .as_ref()
            .and_then(|h| h.get("cwd"))
            .is_none_or(Value::is_null),
        "new_handle.cwd must stay null for unbound comms rooms"
    );
    assert_eq!(
        comms_bridge_reqs.lock().unwrap().len(),
        0,
        "safe read-only agy commands in unbound comms room must NOT hit approval_bridge"
    );
    assert_eq!(
        *comms_outcomes.lock().unwrap(),
        vec![
            json!({ "outcome": "selected", "optionId": "allow" }),
            json!({ "outcome": "selected", "optionId": "allow" }),
            json!({ "outcome": "selected", "optionId": "allow" }),
            json!({ "outcome": "selected", "optionId": "allow" }),
        ]
    );
    let mut auto_resolutions = Vec::new();
    while let Ok(ev) = ev_rx.try_recv() {
        if let ChatTurnEvent::ApprovalResolved {
            approved: true,
            resolution,
            ..
        } = ev
        {
            auto_resolutions.push(resolution);
        }
    }
    assert_eq!(
        auto_resolutions,
        vec!["auto_approved_read_only_inspection".to_string(); 4]
    );

    // Part B: Personal `/chat` session (`is_comms_room_scoped_mcp == false`) under
    // `ApprovalRequired` auto-approves safe read-only `ls -la` while STILL escalating
    // mutating commands (`touch mut.txt`) to `approval_bridge`.
    let chat_outcomes = Arc::new(StdMutex::new(Vec::<Value>::new()));
    let chat_outcomes_c = Arc::clone(&chat_outcomes);
    let chat_transport = Arc::new(
        ScriptedAcpTransport::new().with_default_resolved_cwd(sandbox_dir.path().to_path_buf()),
    );
    let ls_perm = make_agy_perm("ls -la", "List directory contents");
    let touch_perm = make_agy_perm("touch mut.txt", "Create file");
    chat_transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let chat_outcomes_c = Arc::clone(&chat_outcomes_c);
        let perms = vec![(4201, ls_perm.clone()), (4202, touch_perm.clone())];
        async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": { "protocolVersion": 1 } })).await.unwrap();
            let snew = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": "acp_normal_chat_sess" } })).await.unwrap();
            let prompt = rx.recv().await.unwrap();
            for (id, perm) in perms {
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "method": "session/request_permission",
                    "params": perm
                })).await.unwrap();
                let reply = rx.recv().await.unwrap();
                chat_outcomes_c.lock().unwrap().push(reply["result"]["outcome"].clone());
            }
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "ok" }
            })).await.unwrap();
        }
    });

    let chat_provider = AcpChatProvider::with_transport(
        RuntimeKind::Antigravity,
        AcpHarnessConfig::default(),
        chat_transport,
    );
    let mut chat_req =
        sample_turn_request("t_normal_acp_chat", 1, ChatAutonomyMode::ApprovalRequired);
    chat_req.working_directory = Some(sandbox_dir.path().to_str().unwrap().to_string());
    chat_req.mcp_bridge = None;
    let chat_bridge_reqs = Arc::new(StdMutex::new(Vec::new()));
    chat_req.approval_bridge = Some(Arc::new(RecordingDenyBridge {
        requests: Arc::clone(&chat_bridge_reqs),
    }));

    let (chat_ev_tx, _chat_ev_rx) = mpsc::channel(16);
    chat_provider
        .run_turn(chat_req, chat_ev_tx)
        .await
        .expect("normal chat ACP turn succeeds");
    assert_eq!(
        chat_bridge_reqs.lock().unwrap().len(),
        1,
        "personal /chat under ApprovalRequired must auto-approve ls -la and escalate touch mut.txt"
    );
    assert_eq!(
        *chat_outcomes.lock().unwrap(),
        vec![
            json!({ "outcome": "selected", "optionId": "allow" }),
            json!({ "outcome": "selected", "optionId": "deny" }),
        ]
    );
}

#[tokio::test]
async fn acp_read_only_auto_approval_requires_allow_once_and_never_selects_allow_always() {
    struct RecordingApproveBridge {
        requests: Arc<StdMutex<Vec<String>>>,
    }
    #[async_trait]
    impl ChatApprovalBridge for RecordingApproveBridge {
        async fn request_approval(&self, req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            self.requests.lock().unwrap().push(req.summary);
            let card_id = DecisionCardId::new("card_allow_always_guard").unwrap();
            let (tx, rx) = oneshot::channel();
            let _ = tx.send(ChatApprovalDecision::Rejected {
                decision_card_id: Some(card_id.clone()),
                resolution: "rejected".to_string(),
                reason: Some("rejected in test".to_string()),
            });
            Some(PendingChatApproval::new(card_id, rx, || false))
        }
    }

    let ws_dir = tempfile::tempdir().expect("allow_once ws tempdir");
    let ws_str = ws_dir.path().to_str().unwrap().to_string();
    let ws_str_c = ws_str.clone();
    let transport = Arc::new(ScriptedAcpTransport::new());
    let observed_outcomes = Arc::new(StdMutex::new(Vec::<Value>::new()));
    let observed_outcomes_c = Arc::clone(&observed_outcomes);

    transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let outcomes = Arc::clone(&observed_outcomes_c);
        let ws = ws_str_c.clone();
        async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": { "protocolVersion": 1 } }))
                .await
                .unwrap();
            let snew = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": "sess_allow_once" } }))
                .await
                .unwrap();
            let prompt = rx.recv().await.unwrap();

            // Request 1: safe `pwd` offering ONLY `allow_always` + `reject_once` -> MUST NOT auto-approve!
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 9301,
                "method": "session/request_permission",
                "params": {
                    "sessionId": "sess_allow_once",
                    "toolCall": {
                        "kind": "execute",
                        "rawInput": { "CommandLine": "pwd", "Cwd": ws }
                    },
                    "options": [
                        { "optionId": "always_opt", "kind": "allow_always" },
                        { "optionId": "reject_opt", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let reply1 = rx.recv().await.unwrap();
            outcomes.lock().unwrap().push(reply1["result"]["outcome"].clone());

            // Request 2: safe `pwd` offering `allow_always`, `allow_once`, `reject_once` ->
            // MUST auto-approve using strictly `allow_once` optionId.
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 9302,
                "method": "session/request_permission",
                "params": {
                    "sessionId": "sess_allow_once",
                    "toolCall": {
                        "kind": "execute",
                        "rawInput": { "CommandLine": "pwd", "Cwd": ws }
                    },
                    "options": [
                        { "optionId": "always_opt", "kind": "allow_always" },
                        { "optionId": "once_opt", "kind": "allow_once" },
                        { "optionId": "reject_opt", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let reply2 = rx.recv().await.unwrap();
            outcomes.lock().unwrap().push(reply2["result"]["outcome"].clone());

            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "done" }
            }))
            .await
            .unwrap();
        }
    });

    let provider = AcpChatProvider::with_transport(
        RuntimeKind::Antigravity,
        AcpHarnessConfig::default(),
        transport,
    );
    let mut req = sample_turn_request("t_allow_once_only", 1, ChatAutonomyMode::ApprovalRequired);
    req.working_directory = Some(ws_str);
    let mut bridge_cfg = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_allow_once"),
    )
    .with_comms_room_scoped(true);
    bridge_cfg.extra_env.insert(
        "DISPATCH_COMMS_ROOM_ID".to_string(),
        "room_allow_once".to_string(),
    );
    req.mcp_bridge = Some(bridge_cfg);
    let bridge_reqs = Arc::new(StdMutex::new(Vec::new()));
    req.approval_bridge = Some(Arc::new(RecordingApproveBridge {
        requests: Arc::clone(&bridge_reqs),
    }));

    let (ev_tx, mut ev_rx) = mpsc::channel(32);
    provider
        .run_turn(req, ev_tx)
        .await
        .expect("turn must finish cleanly");

    assert_eq!(
        bridge_reqs.lock().unwrap().len(),
        1,
        "safe pwd offering only allow_always must escalate to approval_bridge"
    );
    let outcomes = observed_outcomes.lock().unwrap().clone();
    assert_eq!(
        outcomes,
        vec![
            json!({ "outcome": "selected", "optionId": "reject_opt" }),
            json!({ "outcome": "selected", "optionId": "once_opt" }),
        ]
    );
    let mut auto_resolutions = Vec::new();
    while let Ok(ev) = ev_rx.try_recv() {
        if let ChatTurnEvent::ApprovalResolved {
            approved: true,
            resolution,
            ..
        } = ev
        {
            auto_resolutions.push(resolution);
        }
    }
    assert_eq!(
        auto_resolutions,
        vec!["auto_approved_read_only_inspection".to_string()]
    );
}

#[test]
fn login_shell_wrapper_restricted_to_isolated_codex_only() {
    let ws_dir = tempfile::tempdir().expect("login shell wrapper ws tempdir");
    let ws_str = ws_dir.path().to_str().unwrap();

    // ACP must reject `/bin/bash -lc 'pwd'` while allowing `/bin/bash -c 'pwd'`.
    let acp_login_shell = json!({
        "toolCall": {
            "kind": "execute",
            "rawInput": { "CommandLine": "/bin/bash -lc 'pwd'", "Cwd": ws_str }
        }
    });
    assert!(
        !is_safe_read_only_acp_permission_request(
            &acp_login_shell,
            "execute",
            RuntimeKind::Antigravity,
            Some(ws_str),
        ),
        "ACP must reject login shell -lc wrapper"
    );
    let acp_non_login_shell = json!({
        "toolCall": {
            "kind": "execute",
            "rawInput": { "CommandLine": "/bin/bash -c 'pwd'", "Cwd": ws_str }
        }
    });
    assert!(
        is_safe_read_only_acp_permission_request(
            &acp_non_login_shell,
            "execute",
            RuntimeKind::Antigravity,
            Some(ws_str),
        ),
        "ACP must still permit single non-login -c wrapper"
    );

    // Isolated Codex (`allow_login_shell_wrapper = true`) allows `/bin/bash -lc 'ls -la'`;
    // non-isolated Codex (`allow_login_shell_wrapper = false`) rejects `-lc` and accepts `-c`.
    let codex_login = json!({
        "kind": "command",
        "command": "/bin/bash -lc 'ls -la'",
        "cwd": ws_str,
        "environmentId": "local",
        "availableDecisions": ["accept", "cancel"]
    });
    assert!(is_safe_read_only_codex_command_approval_for_turn(
        &codex_login,
        Some(ws_str),
        None,
        None,
        true,
        true,
    ));
    assert!(!is_safe_read_only_codex_command_approval_for_turn(
        &codex_login,
        Some(ws_str),
        None,
        None,
        false,
        false,
    ));

    let codex_non_login = json!({
        "kind": "command",
        "command": "/bin/bash -c 'ls -la'",
        "cwd": ws_str,
        "environmentId": "local",
        "availableDecisions": ["accept", "cancel"]
    });
    assert!(is_safe_read_only_codex_command_approval_for_turn(
        &codex_non_login,
        Some(ws_str),
        None,
        None,
        false,
        false,
    ));
}

#[test]
fn zsh_wrappers_and_equals_prefixed_paths_are_rejected_fail_closed() {
    let ws_dir = tempfile::tempdir().expect("zsh equals ws tempdir");
    std::fs::write(ws_dir.path().join("=sh"), "decoy\n").unwrap();
    let ws_str = ws_dir.path().to_str().unwrap();

    for rejected in [
        "zsh -c 'cat =sh'",
        "/bin/zsh -c 'ls'",
        "zsh -c 'ls -la'",
        "cat =sh",
        "ls =sh",
    ] {
        assert!(
            !is_safe_read_only_shell_command(rejected, Some(ws_str)),
            "direct shell verifier must reject `{rejected}`"
        );
        let codex_payload = json!({
            "kind": "command",
            "command": rejected,
            "cwd": ws_str,
            "environmentId": "local",
            "availableDecisions": ["accept", "cancel"]
        });
        assert!(
            !is_safe_read_only_codex_command_approval_for_turn(
                &codex_payload,
                Some(ws_str),
                None,
                None,
                true,
                true,
            ),
            "Codex verifier must reject `{rejected}`"
        );
        let acp_payload = json!({
            "toolCall": {
                "kind": "execute",
                "rawInput": { "CommandLine": rejected, "Cwd": ws_str }
            }
        });
        assert!(
            !is_safe_read_only_acp_permission_request(
                &acp_payload,
                "execute",
                RuntimeKind::Antigravity,
                Some(ws_str),
            ),
            "ACP verifier must reject `{rejected}`"
        );
    }
}

#[test]
fn antigravity_only_command_keys_are_scoped_strictly_to_acp_not_codex() {
    let ws_dir = tempfile::tempdir().expect("agy keys scoping ws tempdir");
    let ws_str = ws_dir.path().to_str().unwrap();

    // Real ACP Antigravity execute payload continues to be accepted cleanly.
    let acp_payload = json!({
        "sessionId": "acp_agy_keys_test",
        "toolCall": {
            "sessionUpdate": "tool_call",
            "kind": "execute",
            "name": "run_command",
            "rawInput": {
                "CommandLine": "ls -la",
                "Cwd": ws_str,
                "WaitMsBeforeAsync": 5000,
                "NotificationTimeoutSeconds": 30,
                "toolSummary": "List workspace files",
                "IsDaemon": false
            }
        }
    });
    assert!(
        is_safe_read_only_acp_permission_request(
            &acp_payload,
            "execute",
            RuntimeKind::Antigravity,
            Some(ws_str),
        ),
        "ACP must continue accepting real Antigravity execute keys"
    );

    // Codex must reject every Antigravity-only key fail-closed (both top-level and nested).
    let codex_rejected = [
        json!({ "CommandLine": "ls -la", "cwd": ws_str }),
        json!({ "command": "ls -la", "CommandLine": "ls -la", "cwd": ws_str }),
        json!({ "command": "ls -la", "Cwd": ws_str }),
        json!({ "command": "ls -la", "cwd": ws_str, "WaitMsBeforeAsync": 5000 }),
        json!({ "command": "ls -la", "cwd": ws_str, "NotificationTimeoutSeconds": 30 }),
        json!({ "command": "ls -la", "cwd": ws_str, "toolSummary": "List files" }),
        json!({ "command": "ls -la", "cwd": ws_str, "IsDaemon": false }),
        json!({ "command": "ls -la", "cwd": ws_str, "rawInput": { "CommandLine": "ls -la" } }),
        json!({ "command": "ls -la", "cwd": ws_str, "rawInput": { "Cwd": ws_str } }),
    ];
    for bad in codex_rejected {
        assert!(
            !is_safe_read_only_codex_command_approval_for_turn(
                &bad,
                Some(ws_str),
                None,
                None,
                true,
                true,
            ),
            "Codex verifier must reject Antigravity-only key payload fail-closed: {bad}"
        );
    }
}

#[cfg(unix)]
#[tokio::test]
async fn acp_unbound_comms_canonicalizes_symlinked_resolved_cwd_for_read_only_inspection() {
    struct RecordingDenyBridge {
        requests: Arc<StdMutex<Vec<(ActionType, String)>>>,
    }
    #[async_trait]
    impl ChatApprovalBridge for RecordingDenyBridge {
        async fn request_approval(&self, req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            self.requests
                .lock()
                .unwrap()
                .push((req.action, req.summary.clone()));
            let card_id = DecisionCardId::new("card_symlink_cwd_test").unwrap();
            let (tx, rx) = oneshot::channel();
            let _ = tx.send(ChatApprovalDecision::Rejected {
                decision_card_id: Some(card_id.clone()),
                resolution: "rejected".to_string(),
                reason: Some("declined in test".to_string()),
            });
            Some(PendingChatApproval::new(card_id, rx, || false))
        }
    }

    let base_dir = tempfile::tempdir().expect("symlink cwd base tempdir");
    let real_parent = base_dir.path().join("real_parent");
    let real_work = real_parent.join("work");
    std::fs::create_dir_all(&real_work).unwrap();
    std::fs::write(real_work.join("README.md"), "# canonical sandbox\n").unwrap();
    let link_parent = base_dir.path().join("link_parent");
    std::os::unix::fs::symlink(&real_parent, &link_parent).unwrap();
    let symlinked_work = link_parent.join("work");
    let canon_work = std::fs::canonicalize(&real_work).unwrap();
    let canon_work_str = canon_work.to_str().unwrap().to_string();

    let observed_session_new_cwd = Arc::new(StdMutex::new(None::<String>));
    let observed_cwd_c = Arc::clone(&observed_session_new_cwd);
    let outcomes = Arc::new(StdMutex::new(Vec::<Value>::new()));
    let outcomes_c = Arc::clone(&outcomes);
    let canon_for_perm = canon_work_str.clone();

    let transport = Arc::new(ScriptedAcpTransport::new().with_default_resolved_cwd(symlinked_work));
    transport.push_connection(move |_wd, mut rx, tx, _alive| {
        let observed_cwd_c = Arc::clone(&observed_cwd_c);
        let outcomes_c = Arc::clone(&outcomes_c);
        let canon_for_perm = canon_for_perm.clone();
        async move {
            let init = rx.recv().await.unwrap();
            tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": { "protocolVersion": 1 } }))
                .await
                .unwrap();
            let snew = rx.recv().await.unwrap();
            *observed_cwd_c.lock().unwrap() = snew
                .pointer("/params/cwd")
                .and_then(Value::as_str)
                .map(str::to_string);
            tx.send(json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": "acp_symlink_sess" } }))
                .await
                .unwrap();
            let prompt = rx.recv().await.unwrap();
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": 4301,
                "method": "session/request_permission",
                "params": {
                    "sessionId": "acp_symlink_sess",
                    "toolCall": {
                        "sessionUpdate": "tool_call",
                        "toolCallId": "call_cat_readme",
                        "name": "run_command",
                        "kind": "execute",
                        "rawInput": {
                            "CommandLine": "cat README.md",
                            "Cwd": canon_for_perm
                        }
                    },
                    "options": [
                        { "optionId": "allow", "name": "Allow", "kind": "allow_once" },
                        { "optionId": "deny", "name": "Deny", "kind": "reject_once" }
                    ]
                }
            }))
            .await
            .unwrap();
            let reply = rx.recv().await.unwrap();
            outcomes_c
                .lock()
                .unwrap()
                .push(reply["result"]["outcome"].clone());
            tx.send(json!({
                "jsonrpc": "2.0",
                "id": prompt["id"],
                "result": { "stopReason": "end_turn", "text": "ok" }
            }))
            .await
            .unwrap();
        }
    });

    let provider = AcpChatProvider::with_transport(
        RuntimeKind::Antigravity,
        AcpHarnessConfig::default(),
        transport,
    );
    let mut req = sample_turn_request("t_acp_symlink_cwd", 1, ChatAutonomyMode::ApprovalRequired);
    req.working_directory = None;
    let mut bridge_cfg = McpBridgeConfig::new(
        "http://127.0.0.1:8080",
        RuntimeSecret::new("tok_acp_symlink"),
    )
    .with_comms_room_scoped(true);
    bridge_cfg.extra_env.insert(
        "DISPATCH_COMMS_ROOM_ID".to_string(),
        "room_symlink_1".to_string(),
    );
    req.mcp_bridge = Some(bridge_cfg);
    let bridge_reqs = Arc::new(StdMutex::new(Vec::new()));
    req.approval_bridge = Some(Arc::new(RecordingDenyBridge {
        requests: Arc::clone(&bridge_reqs),
    }));

    let (ev_tx, _ev_rx) = mpsc::channel(16);
    provider
        .run_turn(req, ev_tx)
        .await
        .expect("symlinked resolved_cwd ACP turn succeeds");

    assert_eq!(
        observed_session_new_cwd.lock().unwrap().as_deref(),
        Some(canon_work_str.as_str()),
        "session/new must receive the canonicalized resolved_cwd"
    );
    assert_eq!(
        bridge_reqs.lock().unwrap().len(),
        0,
        "safe read-only inspection under canonicalized resolved_cwd must not hit approval_bridge"
    );
    assert_eq!(
        *outcomes.lock().unwrap(),
        vec![json!({ "outcome": "selected", "optionId": "allow" })]
    );
}

#[test]
fn acp_git_read_only_auto_approval_requires_isolated_git_config() {
    let ws_dir = tempfile::tempdir().expect("acp git isolation ws tempdir");
    std::fs::create_dir_all(ws_dir.path().join(".git")).unwrap();
    std::fs::write(
        ws_dir.path().join(".git/config"),
        "[core]\n\trepositoryformatversion = 0\n\tbare = false\n",
    )
    .unwrap();
    let ws_str = ws_dir.path().to_str().unwrap();

    let git_payloads = [
        json!({
            "sessionId": "acp_git_policy",
            "toolCall": {
                "sessionUpdate": "tool_call",
                "toolCallId": "call_git_direct",
                "name": "run_command",
                "kind": "execute",
                "rawInput": {
                    "CommandLine": "git status",
                    "Cwd": ws_str
                }
            }
        }),
        json!({
            "sessionId": "acp_git_policy",
            "toolCall": {
                "sessionUpdate": "tool_call",
                "toolCallId": "call_git_shell",
                "name": "run_command",
                "kind": "execute",
                "rawInput": {
                    "CommandLine": "/bin/bash -c 'git status'",
                    "Cwd": ws_str
                }
            }
        }),
    ];

    for payload in git_payloads {
        assert!(
            !is_safe_read_only_acp_permission_request_with_git_policy(
                &payload,
                "execute",
                RuntimeKind::Antigravity,
                Some(ws_str),
                false,
            ),
            "ACP git command must fail closed when allow_git_read_only == false: {payload}"
        );
        assert!(
            is_safe_read_only_acp_permission_request_with_git_policy(
                &payload,
                "execute",
                RuntimeKind::Antigravity,
                Some(ws_str),
                true,
            ),
            "ACP git status must be accepted when allow_git_read_only == true: {payload}"
        );
    }

    // Non-git read-only commands remain permitted even when allow_git_read_only == false.
    let ls_payload = json!({
        "sessionId": "acp_git_policy",
        "toolCall": {
            "sessionUpdate": "tool_call",
            "toolCallId": "call_ls",
            "name": "run_command",
            "kind": "execute",
            "rawInput": {
                "CommandLine": "ls -la",
                "Cwd": ws_str
            }
        }
    });
    assert!(is_safe_read_only_acp_permission_request_with_git_policy(
        &ls_payload,
        "execute",
        RuntimeKind::Antigravity,
        Some(ws_str),
        false,
    ));
}

#[test]
fn read_only_shell_pipelines_and_chains_allow_safe_and_reject_adversarial() {
    let ws_dir = tempfile::tempdir().expect("pipeline ws tempdir");
    std::fs::create_dir_all(ws_dir.path().join(".git")).unwrap();
    std::fs::write(
        ws_dir.path().join(".git/config"),
        "[core]\n\trepositoryformatversion = 0\n\tbare = false\n",
    )
    .unwrap();
    std::fs::create_dir_all(ws_dir.path().join("src")).unwrap();
    std::fs::write(ws_dir.path().join("README.md"), "hello:world\nfoo:bar\n").unwrap();
    std::fs::write(ws_dir.path().join("src/lib.rs"), "pub fn hello() {}\n").unwrap();
    std::fs::write(ws_dir.path().join(".env"), "SECRET=1\n").unwrap();
    let ws_str = ws_dir.path().to_str().unwrap();

    // `parse_simple_posix_tokens` itself remains strictly single-command.
    assert!(parse_simple_posix_tokens("ls -la | head -n 5").is_none());
    assert!(parse_simple_posix_tokens("pwd && ls -la").is_none());
    assert!(parse_simple_posix_tokens("ls -la || pwd").is_none());
    assert!(parse_simple_posix_tokens("ls -la; uname -s").is_none());

    // Safe pipelines and chains.
    let safe_commands = [
        "ls -la | head -n 20",
        "ls -la | grep README | wc -l",
        "rg \"hello\" src | sort -u | head -n 10",
        "cat README.md | cut -d: -f1 | uniq -c",
        "cat README.md | tr 'a-z' 'A-Z' | tail -n 5",
        "git log --oneline -n 10 | grep init | wc -l",
        "pwd && ls -la",
        "ls -la; uname -s",
        "ls -la src || ls -la",
        "cat README.md | sort -rn -k 1,1 -t: | uniq -i | head -n 5",
        "cat README.md | tr -d ' ' | cut -c 1-5",
        "uniq README.md",
        "sort -u README.md",
        "cut -d: -f1 README.md",
        "ls -la | rg hello",
        "ls -la | cat | cat | cat | cat | cat | cat | head -n 5", // exactly 8 segments
    ];
    for cmd in safe_commands {
        assert!(
            is_safe_read_only_shell_command(cmd, Some(ws_str)),
            "expected safe read-only pipeline/chain to be ALLOWED: `{cmd}`"
        );
        assert!(
            !is_safe_read_only_shell_command(cmd, None),
            "expected safe read-only pipeline/chain to FAIL CLOSED without workspace: `{cmd}`"
        );

        // ACP Antigravity CommandLine + toolCall.args form.
        let acp_payload = json!({
            "sessionId": "acp_pipe_test",
            "toolCall": {
                "sessionUpdate": "tool_call",
                "name": "run_command",
                "kind": "execute",
                "args": {
                    "CommandLine": cmd,
                    "Cwd": ws_str,
                    "WaitMsBeforeAsync": 5000,
                    "toolSummary": "Inspect workspace"
                },
                "rawInput": {
                    "CommandLine": cmd,
                    "Cwd": ws_str,
                    "WaitMsBeforeAsync": 5000,
                    "toolSummary": "Inspect workspace"
                }
            }
        });
        assert!(
            is_safe_read_only_acp_permission_request(
                &acp_payload,
                "execute",
                RuntimeKind::Antigravity,
                Some(ws_str),
            ),
            "ACP must allow safe pipeline/chain: `{cmd}`"
        );
    }

    // Git pipeline fails closed when `allow_git_read_only == false`.
    let acp_git_pipe = json!({
        "sessionId": "acp_git_pipe",
        "toolCall": {
            "sessionUpdate": "tool_call",
            "name": "run_command",
            "kind": "execute",
            "rawInput": {
                "CommandLine": "git log --oneline -n 10 | grep init | wc -l",
                "Cwd": ws_str
            }
        }
    });
    assert!(!is_safe_read_only_acp_permission_request_with_git_policy(
        &acp_git_pipe,
        "execute",
        RuntimeKind::Antigravity,
        Some(ws_str),
        false,
    ));

    // Codex `/bin/bash -lc '...'` wrapped pipelines & chains with real commandActions and
    // proposedExecpolicyAmendment.
    let codex_allowed_payloads = [
        json!({
            "kind": "command",
            "threadId": "thr_pipe_1",
            "turnId": "turn_pipe_1",
            "itemId": "exec-pipe-1",
            "environmentId": "local",
            "command": "/bin/bash -lc 'ls -la | head -n 20'",
            "cwd": ws_str,
            "commandActions": [
                { "type": "listFiles", "command": "ls -la", "path": null },
                { "type": "unknown", "command": "head -n 20" }
            ],
            "proposedExecpolicyAmendment": ["ls", "-la"],
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "threadId": "thr_pipe_1",
            "turnId": "turn_pipe_1",
            "itemId": "exec-pipe-2",
            "environmentId": "local",
            "command": "/bin/bash -lc 'ls -la | grep README | wc -l'",
            "cwd": ws_str,
            "commandActions": [
                { "type": "listFiles", "command": "ls -la", "path": null },
                { "type": "search", "command": "grep README", "query": "README" },
                { "type": "unknown", "command": "wc -l" }
            ],
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "threadId": "thr_pipe_1",
            "turnId": "turn_pipe_1",
            "itemId": "exec-pipe-3",
            "environmentId": "local",
            "command": ["/bin/bash", "-lc", "rg \"hello\" src | sort -u | head -n 10"],
            "cwd": ws_str,
            "commandActions": [
                { "type": "search", "command": "rg \"hello\" src", "query": "hello", "path": "src" },
                { "type": "unknown", "command": "sort -u" },
                { "type": "unknown", "command": "head -n 10" }
            ],
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "threadId": "thr_pipe_1",
            "turnId": "turn_pipe_1",
            "itemId": "exec-pipe-4",
            "environmentId": "local",
            "command": "/bin/bash -lc 'cat README.md | cut -d: -f1 | uniq -c'",
            "cwd": ws_str,
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "threadId": "thr_pipe_1",
            "turnId": "turn_pipe_1",
            "itemId": "exec-pipe-5",
            "environmentId": "local",
            "command": "/bin/bash -lc \"cat README.md | tr 'a-z' 'A-Z' | tail -n 5\"",
            "cwd": ws_str,
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "threadId": "thr_pipe_1",
            "turnId": "turn_pipe_1",
            "itemId": "exec-pipe-6",
            "environmentId": "local",
            "command": "/bin/bash -lc 'git log --oneline -n 10 | grep init | wc -l'",
            "cwd": ws_str,
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "threadId": "thr_pipe_1",
            "turnId": "turn_pipe_1",
            "itemId": "exec-pipe-7",
            "environmentId": "local",
            "command": "/bin/bash -lc 'pwd && ls -la'",
            "cwd": ws_str,
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "threadId": "thr_pipe_1",
            "turnId": "turn_pipe_1",
            "itemId": "exec-pipe-8",
            "environmentId": "local",
            "command": "/bin/bash -lc 'ls -la; uname -s'",
            "cwd": ws_str,
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "threadId": "thr_pipe_1",
            "turnId": "turn_pipe_1",
            "itemId": "exec-pipe-9",
            "environmentId": "local",
            "command": "/bin/bash -lc 'ls -la src || ls -la'",
            "cwd": ws_str,
            "availableDecisions": ["accept", "cancel"]
        }),
    ];
    for payload in codex_allowed_payloads {
        assert!(
            is_safe_read_only_codex_command_approval_for_turn(
                &payload,
                Some(ws_str),
                Some("thr_pipe_1"),
                Some("turn_pipe_1"),
                true,
                true,
            ),
            "Codex must allow safe wrapped pipeline/chain: {payload}"
        );
    }

    // Adversarial rejections: ALL must return false!
    let rejected_commands = [
        // Disallowed mutating/exec/filter commands
        "ls | tee out.txt",
        "ls | xargs rm",
        "ls | sed -i 's/a/b/' README.md",
        "ls | awk '{system(\"id\")}'",
        "ls | jq .",
        "cd src && ls",
        // Redirections and bash stderr pipe
        "ls > out.txt",
        "ls >> out.txt",
        "cat < README.md",
        "ls 2>&1 | head -n 5",
        "ls |& head -n 5",
        // Backgrounding and mutating chains
        "ls & id",
        "ls && rm -rf .",
        "ls || touch evil.txt",
        "ls; touch evil.txt",
        // Malformed / leading / trailing / empty / triple operators
        "ls |",
        "| ls",
        "ls &&",
        "&& ls",
        "ls ||",
        "|| ls",
        "ls ;",
        "; ls",
        "ls ;; pwd",
        "ls ; ; pwd",
        "ls | | head -n 5",
        "ls &&& pwd",
        "ls ||| pwd",
        // Path escapes / sensitive files / pathless rg --files inside pipes
        "ls | cat /etc/passwd",
        "ls | cat .env",
        "ls | grep foo .env",
        "ls | grep foo .",
        "ls | rg --files",
        "ls | rg --files .",
        "ls | rg --hidden foo",
        "ls | rg -u foo",
        // Forbidden sort flags
        "ls | sort -o out.txt",
        "ls | sort --output=out.txt",
        "ls | sort --compress-program=sh",
        "ls | sort --files0-from=README.md",
        "ls | sort -T /tmp",
        "ls | sort --temporary-directory=/tmp",
        "ls | sort --random-source=/dev/urandom",
        "ls | sort -S 1G",
        "ls | sort --buffer-size=1G",
        "ls | sort --parallel=4",
        "ls | sort --batch-size=4",
        // CRITICAL POSIX uniq output-file protections
        "ls | uniq out.txt",
        "uniq README.md out.txt",
        "ls | uniq README.md",
        "ls | uniq -- README.md",
        // Follow / substitution / nested shell wrappers
        "ls | tail -f",
        "ls | tail --follow",
        "ls | tail -F",
        "ls | head -n 5 | $(id)",
        "ls | bash -c 'head -n 5'",
        "bash -c 'ls' && bash -c 'pwd'",
        // Standalone pathless filters MUST remain rejected when NOT fed by a pipe
        "cat",
        "head -n 5",
        "tail -n 5",
        "wc -l",
        "grep foo",
        "rg foo",
        "sort",
        "uniq",
        "cut -f1",
        "tr a b",
        // Non-pipe chain operators MUST reset `receives_stdin_pipe = false`
        "pwd && head -n 5",
        "ls -la; wc -l",
        "ls -la || grep foo",
        "pwd && tr a b",
        "ls -la && uniq",
        // Exceeding MAX_READ_ONLY_PIPELINE_SEGMENTS (9 segments)
        "ls -la | cat | cat | cat | cat | cat | cat | cat | head -n 5",
        // tr invalid operand counts / flags
        "ls | tr",
        "ls | tr a b c",
        "ls | tr -z a b",
        // cut invalid list syntax / missing mode
        "ls | cut -f abc",
        "ls | cut -d:",
        "ls | cut -f1 /etc/passwd",
    ];
    for cmd in rejected_commands {
        assert!(
            !is_safe_read_only_shell_command(cmd, Some(ws_str)),
            "direct shell verifier MUST reject adversarial pipeline/chain: `{cmd}`"
        );
        let acp_bad = json!({
            "sessionId": "acp_pipe_bad",
            "toolCall": {
                "sessionUpdate": "tool_call",
                "name": "run_command",
                "kind": "execute",
                "rawInput": {
                    "CommandLine": cmd,
                    "Cwd": ws_str
                }
            }
        });
        assert!(
            !is_safe_read_only_acp_permission_request(
                &acp_bad,
                "execute",
                RuntimeKind::Antigravity,
                Some(ws_str),
            ),
            "ACP verifier MUST reject adversarial pipeline/chain: `{cmd}`"
        );
    }

    // Codex-specific adversarial cases:
    // 1. Spoofed pathless `commandActions` when primary command is NOT piped.
    // 2. Spoofed downstream `commandActions` that does NOT match verified piped segment.
    // 3. Non-wrapper JSON array containing literal `|` must NOT be split.
    // 4. Nested shell wrapper inside `/bin/bash -lc '...'`.
    // 5. Login shell `-lc` rejected when `allow_login_shell_wrapper == false`.
    let codex_rejected_payloads = [
        json!({
            "kind": "command",
            "command": "/bin/bash -lc 'ls -la'",
            "cwd": ws_str,
            "commandActions": [
                { "type": "listFiles", "command": "ls -la", "path": null },
                { "type": "unknown", "command": "head -n 5" }
            ],
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "command": "/bin/bash -lc 'ls -la | head -n 5'",
            "cwd": ws_str,
            "commandActions": [
                { "type": "listFiles", "command": "ls -la", "path": null },
                { "type": "unknown", "command": "tail -n 5" }
            ],
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "command": "/bin/bash -lc 'pwd && ls -la'",
            "cwd": ws_str,
            "commandActions": [
                { "type": "unknown", "command": "head -n 5" }
            ],
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "command": ["ls", "-la", "|", "head", "-n", "5"],
            "cwd": ws_str,
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "command": "/bin/bash -lc 'ls -la | bash -c \"head -n 5\"'",
            "cwd": ws_str,
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "command": "/bin/bash -lc 'ls -la' | head -n 5",
            "cwd": ws_str,
            "availableDecisions": ["accept", "cancel"]
        }),
        json!({
            "kind": "command",
            "command": "/bin/bash -lc 'ls -la | head -n 5'",
            "cwd": ws_str,
            "proposedExecpolicyAmendment": ["head", "-n", "5"],
            "availableDecisions": ["accept", "cancel"]
        }),
    ];
    for bad in codex_rejected_payloads {
        assert!(
            !is_safe_read_only_codex_command_approval(&bad, Some(ws_str)),
            "Codex verifier MUST reject adversarial payload: {bad}"
        );
    }

    // Wrapper `-lc` with pipeline rejected when `allow_login_shell_wrapper == false`.
    let lc_pipe = json!({
        "kind": "command",
        "command": "/bin/bash -lc 'ls -la | head -n 5'",
        "cwd": ws_str,
        "availableDecisions": ["accept", "cancel"]
    });
    assert!(!is_safe_read_only_codex_command_approval_for_turn(
        &lc_pipe,
        Some(ws_str),
        None,
        None,
        false,
        true,
    ));
}

#[tokio::test]
async fn acp_and_codex_unbound_comms_auto_approve_safe_pipelines_while_normal_chat_escalates() {
    struct RecordingDenyBridge {
        requests: Arc<StdMutex<Vec<(ActionType, String)>>>,
    }
    #[async_trait]
    impl ChatApprovalBridge for RecordingDenyBridge {
        async fn request_approval(&self, req: ChatApprovalRequest) -> Option<PendingChatApproval> {
            self.requests
                .lock()
                .unwrap()
                .push((req.action, req.summary.clone()));
            let card_id = DecisionCardId::new("card_pipe_provider_test").unwrap();
            let (tx, rx) = oneshot::channel();
            let _ = tx.send(ChatApprovalDecision::Rejected {
                decision_card_id: Some(card_id.clone()),
                resolution: "rejected".to_string(),
                reason: Some("declined in test".to_string()),
            });
            Some(PendingChatApproval::new(card_id, rx, || false))
        }
    }

    let sandbox_dir = tempfile::tempdir().expect("pipeline provider sandbox dir");
    std::fs::write(sandbox_dir.path().join("README.md"), "# sandbox\n").unwrap();

    let make_agy_pipe_perm = |cmd: &str| {
        json!({
            "sessionId": "acp_pipe_sess",
            "toolCall": {
                "sessionUpdate": "tool_call",
                "toolCallId": format!("call_{cmd}"),
                "name": "run_command",
                "args": {
                    "CommandLine": cmd,
                    "WaitMsBeforeAsync": 5000,
                    "toolSummary": "List top entries"
                },
                "status": "pending",
                "kind": "execute",
                "title": cmd,
                "rawInput": {
                    "CommandLine": cmd,
                    "WaitMsBeforeAsync": 5000,
                    "toolSummary": "List top entries"
                }
            },
            "options": [
                { "optionId": "allow", "name": "Allow", "kind": "allow_once" },
                { "optionId": "deny", "name": "Deny", "kind": "reject_once" }
            ]
        })
    };

    // 1A. ACP unbound `/comms` room auto-approves `ls -la | head -n 5`.
    {
        let outcomes = Arc::new(StdMutex::new(Vec::<Value>::new()));
        let outcomes_c = Arc::clone(&outcomes);
        let transport = Arc::new(
            ScriptedAcpTransport::new().with_default_resolved_cwd(sandbox_dir.path().to_path_buf()),
        );
        let perm = make_agy_pipe_perm("ls -la | head -n 5");
        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let outcomes_c = Arc::clone(&outcomes_c);
            let perm = perm.clone();
            async move {
                let init = rx.recv().await.unwrap();
                tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": { "protocolVersion": 1 } }))
                    .await
                    .unwrap();
                let snew = rx.recv().await.unwrap();
                tx.send(json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": "acp_pipe_sess" } }))
                    .await
                    .unwrap();
                let prompt = rx.recv().await.unwrap();
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": 5101,
                    "method": "session/request_permission",
                    "params": perm
                }))
                .await
                .unwrap();
                let reply = rx.recv().await.unwrap();
                outcomes_c.lock().unwrap().push(reply["result"]["outcome"].clone());
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt["id"],
                    "result": { "stopReason": "end_turn", "text": "ok" }
                }))
                .await
                .unwrap();
            }
        });

        let provider = AcpChatProvider::with_transport(
            RuntimeKind::Antigravity,
            AcpHarnessConfig::default(),
            transport,
        );
        let mut req =
            sample_turn_request("t_acp_pipe_comms", 1, ChatAutonomyMode::ApprovalRequired);
        req.working_directory = None;
        let mut bridge_cfg = McpBridgeConfig::new(
            "http://127.0.0.1:8080",
            RuntimeSecret::new("tok_acp_pipe_comms"),
        )
        .with_comms_room_scoped(true);
        bridge_cfg.extra_env.insert(
            "DISPATCH_COMMS_ROOM_ID".to_string(),
            "room_pipe_acp".to_string(),
        );
        req.mcp_bridge = Some(bridge_cfg);
        let bridge_reqs = Arc::new(StdMutex::new(Vec::new()));
        req.approval_bridge = Some(Arc::new(RecordingDenyBridge {
            requests: Arc::clone(&bridge_reqs),
        }));

        let (ev_tx, _ev_rx) = mpsc::channel(16);
        provider
            .run_turn(req, ev_tx)
            .await
            .expect("ACP comms pipeline turn succeeds");
        assert_eq!(bridge_reqs.lock().unwrap().len(), 0);
        assert_eq!(
            *outcomes.lock().unwrap(),
            vec![json!({ "outcome": "selected", "optionId": "allow" })]
        );
    }

    // 1B. ACP personal `/chat` auto-approves safe `ls -la | head -n 5` and escalates mutating `touch mut.txt`.
    {
        let outcomes = Arc::new(StdMutex::new(Vec::<Value>::new()));
        let outcomes_c = Arc::clone(&outcomes);
        let transport = Arc::new(
            ScriptedAcpTransport::new().with_default_resolved_cwd(sandbox_dir.path().to_path_buf()),
        );
        let safe_perm = make_agy_pipe_perm("ls -la | head -n 5");
        let mut_perm = make_agy_pipe_perm("touch mut.txt");
        transport.push_connection(move |_wd, mut rx, tx, _alive| {
            let outcomes_c = Arc::clone(&outcomes_c);
            let perms = vec![(5102, safe_perm.clone()), (5103, mut_perm.clone())];
            async move {
                let init = rx.recv().await.unwrap();
                tx.send(json!({ "jsonrpc": "2.0", "id": init["id"], "result": { "protocolVersion": 1 } }))
                    .await
                    .unwrap();
                let snew = rx.recv().await.unwrap();
                tx.send(json!({ "jsonrpc": "2.0", "id": snew["id"], "result": { "sessionId": "acp_pipe_chat" } }))
                    .await
                    .unwrap();
                let prompt = rx.recv().await.unwrap();
                for (id, perm) in perms {
                    tx.send(json!({
                        "jsonrpc": "2.0",
                        "id": id,
                        "method": "session/request_permission",
                        "params": perm
                    }))
                    .await
                    .unwrap();
                    let reply = rx.recv().await.unwrap();
                    outcomes_c.lock().unwrap().push(reply["result"]["outcome"].clone());
                }
                tx.send(json!({
                    "jsonrpc": "2.0",
                    "id": prompt["id"],
                    "result": { "stopReason": "end_turn", "text": "ok" }
                }))
                .await
                .unwrap();
            }
        });

        let provider = AcpChatProvider::with_transport(
            RuntimeKind::Antigravity,
            AcpHarnessConfig::default(),
            transport,
        );
        let mut req = sample_turn_request("t_acp_pipe_chat", 1, ChatAutonomyMode::ApprovalRequired);
        req.working_directory = Some(sandbox_dir.path().to_str().unwrap().to_string());
        req.mcp_bridge = None;
        let bridge_reqs = Arc::new(StdMutex::new(Vec::new()));
        req.approval_bridge = Some(Arc::new(RecordingDenyBridge {
            requests: Arc::clone(&bridge_reqs),
        }));

        let (ev_tx, _ev_rx) = mpsc::channel(16);
        provider
            .run_turn(req, ev_tx)
            .await
            .expect("ACP normal chat pipeline turn succeeds");
        assert_eq!(bridge_reqs.lock().unwrap().len(), 1);
        assert_eq!(
            *outcomes.lock().unwrap(),
            vec![
                json!({ "outcome": "selected", "optionId": "allow" }),
                json!({ "outcome": "selected", "optionId": "deny" }),
            ]
        );
    }

    // 2A. Codex unbound `/comms` room auto-approves `/bin/bash -lc 'ls -la | head -n 5'`.
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let decisions = Arc::new(StdMutex::new(Vec::<String>::new()));
        let decisions_c = Arc::clone(&decisions);

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            let mut observed_cwd = String::new();
            while let Some(Ok(Message::Text(txt))) = ws.next().await {
                let v: Value = serde_json::from_str(&txt).unwrap();
                let id = v.get("id").cloned();
                let method = v.get("method").and_then(Value::as_str).unwrap_or("");
                match method {
                    "initialize" => {
                        ws.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": id, "result": { "capabilities": {} } })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    "thread/start" => {
                        observed_cwd = v["params"]
                            .get("cwd")
                            .and_then(Value::as_str)
                            .unwrap_or("")
                            .to_string();
                        ws.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": { "thread": { "id": "thr_pipe_comms" } }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    "turn/start" => {
                        ws.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": { "turn": { "id": "turn_pipe_comms" } }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();

                        let pipe_params = json!({
                            "kind": "command",
                            "threadId": "thr_pipe_comms",
                            "turnId": "turn_pipe_comms",
                            "itemId": "exec-pipe-live-1",
                            "startedAtMs": 1798651630026_u64,
                            "environmentId": "local",
                            "command": "/bin/bash -lc 'ls -la | head -n 5'",
                            "cwd": observed_cwd,
                            "commandActions": [
                                { "type": "listFiles", "command": "ls -la", "path": null },
                                { "type": "unknown", "command": "head -n 5" }
                            ],
                            "proposedExecpolicyAmendment": ["ls", "-la"],
                            "availableDecisions": [
                                "accept",
                                { "acceptWithExecpolicyAmendment": { "execpolicy_amendment": ["ls", "-la"] } },
                                "cancel"
                            ]
                        });
                        ws.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": 9951,
                                "method": "item/commandExecution/requestApproval",
                                "params": pipe_params
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                        if let Some(Ok(Message::Text(reply_txt))) = ws.next().await {
                            let reply: Value = serde_json::from_str(&reply_txt).unwrap();
                            decisions_c.lock().unwrap().push(
                                reply["result"]["decision"]
                                    .as_str()
                                    .unwrap_or("")
                                    .to_string(),
                            );
                        }
                        ws.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "method": "turn/completed",
                                "params": { "turn": { "id": "turn_pipe_comms", "status": "completed" } }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                        break;
                    }
                    _ => {}
                }
            }
        });

        let codex = CodexChatProvider::new(
            CodexAdapterConfig::new(format!("ws://{addr}")).with_isolated_home(true),
        )
        .expect("valid loopback codex config");
        let mut req =
            sample_turn_request("t_codex_pipe_comms", 1, ChatAutonomyMode::ApprovalRequired);
        req.working_directory = None;
        let mut bridge_cfg = McpBridgeConfig::new(
            "http://127.0.0.1:8080",
            RuntimeSecret::new("tok_codex_pipe_comms"),
        )
        .with_comms_room_scoped(true);
        bridge_cfg.extra_env.insert(
            "DISPATCH_COMMS_ROOM_ID".to_string(),
            "room_pipe_codex".to_string(),
        );
        req.mcp_bridge = Some(bridge_cfg);
        let bridge_reqs = Arc::new(StdMutex::new(Vec::new()));
        req.approval_bridge = Some(Arc::new(RecordingDenyBridge {
            requests: Arc::clone(&bridge_reqs),
        }));

        let (ev_tx, _ev_rx) = mpsc::channel(16);
        codex
            .run_turn(req, ev_tx)
            .await
            .expect("Codex comms pipeline turn succeeds");
        server.await.unwrap();
        assert_eq!(bridge_reqs.lock().unwrap().len(), 0);
        assert_eq!(*decisions.lock().unwrap(), vec!["accept".to_string()]);
    }

    // 2B. Codex personal `/chat` auto-approves safe `/bin/bash -lc 'ls -la | head -n 5'` and escalates mutating `touch mut.txt`.
    {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let decisions = Arc::new(StdMutex::new(Vec::<String>::new()));
        let decisions_c = Arc::clone(&decisions);
        let ws_str = sandbox_dir.path().to_str().unwrap().to_string();
        let ws_str_srv = ws_str.clone();

        let server = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let mut ws = tokio_tungstenite::accept_async(stream).await.unwrap();
            while let Some(Ok(Message::Text(txt))) = ws.next().await {
                let v: Value = serde_json::from_str(&txt).unwrap();
                let id = v.get("id").cloned();
                let method = v.get("method").and_then(Value::as_str).unwrap_or("");
                match method {
                    "initialize" => {
                        ws.send(Message::Text(
                            json!({ "jsonrpc": "2.0", "id": id, "result": { "capabilities": {} } })
                                .to_string()
                                .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    "thread/start" => {
                        ws.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": { "thread": { "id": "thr_pipe_chat" } }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                    }
                    "turn/start" => {
                        ws.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "id": id,
                                "result": { "turn": { "id": "turn_pipe_chat" } }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();

                        for (rpc_id, req_params) in [
                            (
                                9952,
                                json!({
                                    "kind": "command",
                                    "threadId": "thr_pipe_chat",
                                    "turnId": "turn_pipe_chat",
                                    "itemId": "exec-pipe-chat-1",
                                    "environmentId": "local",
                                    "command": "/bin/bash -lc 'ls -la | head -n 5'",
                                    "cwd": ws_str_srv,
                                    "commandActions": [
                                        { "type": "listFiles", "command": "ls -la", "path": null },
                                        { "type": "unknown", "command": "head -n 5" }
                                    ],
                                    "availableDecisions": ["accept", "decline", "cancel"]
                                }),
                            ),
                            (
                                9953,
                                json!({
                                    "kind": "command",
                                    "threadId": "thr_pipe_chat",
                                    "turnId": "turn_pipe_chat",
                                    "itemId": "exec-pipe-chat-2",
                                    "environmentId": "local",
                                    "command": "/bin/bash -lc 'touch mut.txt'",
                                    "cwd": ws_str_srv,
                                    "availableDecisions": ["accept", "decline", "cancel"]
                                }),
                            ),
                        ] {
                            ws.send(Message::Text(
                                json!({
                                    "jsonrpc": "2.0",
                                    "id": rpc_id,
                                    "method": "item/commandExecution/requestApproval",
                                    "params": req_params
                                })
                                .to_string()
                                .into(),
                            ))
                            .await
                            .unwrap();
                            if let Some(Ok(Message::Text(reply_txt))) = ws.next().await {
                                let reply: Value = serde_json::from_str(&reply_txt).unwrap();
                                decisions_c.lock().unwrap().push(
                                    reply["result"]["decision"]
                                        .as_str()
                                        .unwrap_or("")
                                        .to_string(),
                                );
                            }
                        }
                        ws.send(Message::Text(
                            json!({
                                "jsonrpc": "2.0",
                                "method": "turn/completed",
                                "params": { "turn": { "id": "turn_pipe_chat", "status": "completed" } }
                            })
                            .to_string()
                            .into(),
                        ))
                        .await
                        .unwrap();
                        break;
                    }
                    _ => {}
                }
            }
        });

        let codex = CodexChatProvider::new(
            CodexAdapterConfig::new(format!("ws://{addr}")).with_isolated_home(true),
        )
        .expect("valid loopback codex config");
        let mut req =
            sample_turn_request("t_codex_pipe_chat", 1, ChatAutonomyMode::ApprovalRequired);
        req.working_directory = Some(ws_str);
        req.mcp_bridge = None;
        let bridge_reqs = Arc::new(StdMutex::new(Vec::new()));
        req.approval_bridge = Some(Arc::new(RecordingDenyBridge {
            requests: Arc::clone(&bridge_reqs),
        }));

        let (ev_tx, _ev_rx) = mpsc::channel(16);
        let out = codex
            .run_turn(req, ev_tx)
            .await
            .expect("Codex normal chat pipeline turn succeeds");
        server.await.unwrap();
        assert!(
            out.new_handle.is_some(),
            "bound personal /chat Codex turn must preserve resumable handle"
        );
        assert_eq!(bridge_reqs.lock().unwrap().len(), 1);
        assert_eq!(
            *decisions.lock().unwrap(),
            vec!["accept".to_string(), "decline".to_string()]
        );
    }
}

#[test]
fn read_only_pipeline_container_intersection_quoted_ops_and_strict_filter_grammars() {
    let ws_dir = tempfile::tempdir().expect("pipeline audit regression workspace");
    std::fs::create_dir_all(ws_dir.path().join(".git")).unwrap();
    std::fs::write(
        ws_dir.path().join(".git/config"),
        "[core]\n\trepositoryformatversion = 0\n\tbare = false\n",
    )
    .unwrap();
    std::fs::create_dir_all(ws_dir.path().join("src")).unwrap();
    std::fs::write(
        ws_dir.path().join("README.md"),
        "hello|world;1\nfoo|bar;2\n",
    )
    .unwrap();
    std::fs::write(
        ws_dir.path().join("src/lib.rs"),
        "pub fn a() {}\npub fn b() {}\n",
    )
    .unwrap();
    let ws_str = ws_dir.path().to_str().unwrap();

    // 1. Codex container piped-segment intersection: never pool piped segments across
    // mismatched `command` and `rawInput.command` containers.
    for action_type in ["unknown", "read", "search", "listFiles"] {
        let mismatch_top_non_piped = json!({
            "kind": "command",
            "command": "pwd",
            "rawInput": {
                "command": "ls | head -n 5"
            },
            "cwd": ws_str,
            "commandActions": [
                { "type": action_type, "command": "head -n 5" }
            ],
            "availableDecisions": ["accept", "cancel"]
        });
        assert!(
            !is_safe_read_only_codex_command_approval(&mismatch_top_non_piped, Some(ws_str)),
            "mismatched containers (pwd vs ls | head -n 5) MUST fail closed for action type `{action_type}`"
        );

        let mismatch_raw_non_piped = json!({
            "kind": "command",
            "command": "ls | head -n 5",
            "rawInput": {
                "command": "pwd"
            },
            "cwd": ws_str,
            "commandActions": [
                { "type": action_type, "command": "head -n 5" }
            ],
            "availableDecisions": ["accept", "cancel"]
        });
        assert!(
            !is_safe_read_only_codex_command_approval(&mismatch_raw_non_piped, Some(ws_str)),
            "mismatched containers (ls | head -n 5 vs pwd) MUST fail closed for action type `{action_type}`"
        );

        let mismatch_different_pipes = json!({
            "kind": "command",
            "command": "ls | head -n 5",
            "rawInput": {
                "command": "ls | tail -n 5"
            },
            "cwd": ws_str,
            "commandActions": [
                { "type": action_type, "command": "head -n 5" }
            ],
            "availableDecisions": ["accept", "cancel"]
        });
        assert!(
            !is_safe_read_only_codex_command_approval(&mismatch_different_pipes, Some(ws_str)),
            "mismatched piped containers MUST fail closed for action type `{action_type}`"
        );
    }

    // Matching containers retain shared piped segments and succeed.
    let matching_containers = json!({
        "kind": "command",
        "command": "/bin/bash -lc 'ls -la | head -n 5'",
        "rawInput": {
            "command": "ls -la | head -n 5"
        },
        "cwd": ws_str,
        "commandActions": [
            { "type": "listFiles", "command": "ls -la", "path": null },
            { "type": "unknown", "command": "head -n 5" }
        ],
        "availableDecisions": ["accept", "cancel"]
    });
    assert!(is_safe_read_only_codex_command_approval(
        &matching_containers,
        Some(ws_str)
    ));

    // 2. Quoted literal `;`, `|`, `&` permitted ONLY in grep/rg patterns, cut delimiters,
    // and tr character sets, plus valid sort/cut/tr grammar cases.
    let allowed_commands = [
        "ls -la | grep -E 'foo|bar'",
        "grep -E 'a|b' src/lib.rs",
        "grep -e 'foo|bar' src/lib.rs",
        "grep --regexp='foo|bar' src/lib.rs",
        "rg 'foo|bar' src",
        "ls -la | cut -d'|' -f1",
        "ls -la | cut -d '|' -f1",
        "ls -la | cut --delimiter=';' --output-delimiter='|' -f1",
        "ls -la | tr ';' ','",
        "ls -la | tr -d ';'",
        "ls -la | tr -s ';'",
        "ls -la | tr -s 'a-z' 'A-Z'",
        "ls -la | tr -ds ';' ','",
        "ls -la | sort -k1,2",
        "ls -la | sort -k1.2,3.4nr",
        "ls -la | sort --key=2nr",
        "ls -la | cut -f1,3-5,7-",
        "ls -la | cut -c-5",
    ];
    for cmd in allowed_commands {
        assert!(
            is_safe_read_only_shell_command(cmd, Some(ws_str)),
            "expected read-only command to be ALLOWED: `{cmd}`"
        );
        let acp_payload = json!({
            "sessionId": "acp_quoted_ops_ok",
            "toolCall": {
                "sessionUpdate": "tool_call",
                "name": "run_command",
                "kind": "execute",
                "rawInput": {
                    "CommandLine": cmd,
                    "Cwd": ws_str
                }
            }
        });
        assert!(
            is_safe_read_only_acp_permission_request(
                &acp_payload,
                "execute",
                RuntimeKind::Antigravity,
                Some(ws_str),
            ),
            "ACP must allow read-only command: `{cmd}`"
        );
    }

    // Codex wrapper with quoted alternation inside piped grep and matching commandActions.
    let codex_quoted_pipe = json!({
        "kind": "command",
        "command": "/bin/bash -lc \"ls -la | grep -E 'foo|bar'\"",
        "cwd": ws_str,
        "commandActions": [
            { "type": "listFiles", "command": "ls -la", "path": null },
            { "type": "search", "command": "grep -E 'foo|bar'", "query": "foo|bar" }
        ],
        "availableDecisions": ["accept", "cancel"]
    });
    assert!(is_safe_read_only_codex_command_approval(
        &codex_quoted_pipe,
        Some(ws_str)
    ));

    // 3. Reject legacy `sort +POS`, unquoted metacharacters, quoted metacharacters in
    // paths/git/find/other commands, malformed `sort -k`, malformed/conflicting `cut`, and
    // invalid `tr` operand arities.
    let rejected_commands = [
        // Legacy sort +POS
        "sort +1",
        "sort +1 -2",
        "ls | sort +1",
        // Unquoted alternation splits into disallowed command
        "ls | grep -E foo|bar",
        // Quoted `;`/`|`/`&` MUST still fail closed on paths and non-exempt commands
        "cat 'a|b'",
        "cat 'a;b'",
        "cat 'a&b'",
        "grep -E 'foo|bar' 'a|b'",
        "rg 'foo|bar' 'a|b'",
        "cut -d'|' -f1 'a|b'",
        "git log --grep='foo|bar'",
        "find src -name 'a|b'",
        "sort -t '|' README.md",
        "stat -c 'a;b' README.md",
        // Always-forbidden characters remain rejected even inside quotes
        "ls -la | grep -E \"$(id)\"",
        "ls -la | grep -E '`id`'",
        "grep -E \"foo$bar\" src/lib.rs",
        // Strict sort -k grammar
        "ls | sort -k1,,2",
        "ls | sort -k 1,,2",
        "ls | sort --key=1,,2",
        "ls | sort -k0",
        "ls | sort -k1.0",
        "ls | sort -k1.",
        "ls | sort -k1,2,3",
        "ls | sort -k1,",
        "ls | sort -k,2",
        // Strict cut range-list and single-selector enforcement
        "ls | cut -f1--2",
        "ls | cut -f 1--2",
        "ls | cut -f0",
        "ls | cut -f1,",
        "ls | cut -f,1",
        "ls | cut -f-",
        "ls | cut -f5-2",
        "ls | cut -f1 -b2",
        "ls | cut -b1 -c2",
        "ls | cut -f1 --bytes=2",
        "ls | cut -f1 -f2",
        // Strict POSIX tr operand arity
        "ls | tr a",
        "ls | tr -d a b",
        "ls | tr --delete a b",
        "ls | tr -cd a b",
        "ls | tr -ds a",
        "ls | tr -d -s a",
    ];
    for cmd in rejected_commands {
        assert!(
            !is_safe_read_only_shell_command(cmd, Some(ws_str)),
            "expected command to FAIL CLOSED: `{cmd}`"
        );
        let acp_bad = json!({
            "sessionId": "acp_audit_bad",
            "toolCall": {
                "sessionUpdate": "tool_call",
                "name": "run_command",
                "kind": "execute",
                "rawInput": {
                    "CommandLine": cmd,
                    "Cwd": ws_str
                }
            }
        });
        assert!(
            !is_safe_read_only_acp_permission_request(
                &acp_bad,
                "execute",
                RuntimeKind::Antigravity,
                Some(ws_str),
            ),
            "ACP MUST reject command: `{cmd}`"
        );
    }
}

#[test]
fn read_only_enforces_strict_option_before_operand_ordering_and_uniq_legacy_plus_guards() {
    let ws_dir = tempfile::tempdir().expect("option ordering regression workspace");
    std::fs::create_dir_all(ws_dir.path().join("src")).unwrap();
    std::fs::write(ws_dir.path().join("README.md"), "alpha:1\nbeta:2\n").unwrap();
    std::fs::write(ws_dir.path().join("src/lib.rs"), "pub fn root() {}\n").unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink("/etc/passwd", ws_dir.path().join("-n"))
        .expect("create dash-prefixed symlink");
    let ws_str = ws_dir.path().to_str().unwrap();

    // Options placed before operands remain allowed.
    let allowed_commands = [
        "uniq -c README.md",
        "ls -la | uniq -c",
        "ls -la | grep -n root",
        "ls -la | grep -A 1 root",
        "grep -n root src/lib.rs",
        "rg -i root src",
        "ls -la | rg -n root",
        "sort -k 1 README.md",
        "cut -f1 -s README.md",
        "cat -n README.md",
        "head -n 5 README.md",
        "tail -n 5 README.md",
        "tail -n +5 README.md",
        "wc -l README.md",
        "ls -la | tr -d 'a'",
        "ls -la README.md",
        "file -b README.md",
        "stat -c %s README.md",
        "tree -L 2 src",
    ];
    for cmd in allowed_commands {
        assert!(
            is_safe_read_only_shell_command(cmd, Some(ws_str)),
            "expected option-before-operand command to be ALLOWED: `{cmd}`"
        );
    }

    // Trailing flags, `--`, or legacy `+N` after/before operands MUST fail closed.
    let rejected_commands = [
        // Strict `uniq` single-input ordering (prevent non-permuting getopt from opening 2nd arg as output file)
        "uniq README.md -c",
        "uniq README.md --count",
        "uniq README.md -f1",
        "uniq README.md --",
        "uniq -- README.md -c",
        // Legacy `+N` syntax in `uniq`
        "uniq +1",
        "uniq -c +1",
        "ls -la | uniq +1",
        // Legacy `+`-prefixed obsolete options in `head` / `tail`
        "tail +5",
        "tail +1f README.md",
        "tail +f README.md",
        "ls -la | tail +1f",
        "head +5 README.md",
        // Strict POSIX option-before-operand ordering across grep/egrep/fgrep/rg
        "ls -la | grep root -n",
        "ls -la | grep root -A 1",
        "grep root src/lib.rs -n",
        "grep root -- src/lib.rs",
        "ls -la | egrep root -n",
        "ls -la | fgrep root -n",
        "rg root -i src",
        "rg root src -n",
        "ls -la | rg root -n",
        // Strict POSIX option-before-operand ordering across sort/cut/cat/head/tail/wc/tr
        "sort README.md -k 1",
        "sort README.md --",
        "cut -f1 README.md -s",
        "cut -f1 README.md --",
        "cat README.md -n",
        "cat README.md --",
        "head README.md -n 5",
        "head README.md --",
        "tail README.md -n 5",
        "wc README.md -l",
        "wc README.md --",
        "ls -la | tr 'a' -d",
        "ls -la | tr 'a' -- 'b'",
        // Strict POSIX option-before-operand ordering across ls/file/stat/tree
        "ls README.md -n",
        "ls README.md --",
        "file README.md -b",
        "file README.md --",
        "stat README.md -t",
        "stat README.md --",
        "tree src -n",
        "tree src --",
    ];
    for cmd in rejected_commands {
        assert!(
            !is_safe_read_only_shell_command(cmd, Some(ws_str)),
            "expected trailing-option or legacy-plus command to FAIL CLOSED: `{cmd}`"
        );
        let acp_bad = json!({
            "sessionId": "acp_option_ordering_bad",
            "toolCall": {
                "sessionUpdate": "tool_call",
                "name": "run_command",
                "kind": "execute",
                "rawInput": {
                    "CommandLine": cmd,
                    "Cwd": ws_str
                }
            }
        });
        assert!(
            !is_safe_read_only_acp_permission_request(
                &acp_bad,
                "execute",
                RuntimeKind::Antigravity,
                Some(ws_str),
            ),
            "ACP MUST reject trailing-option or legacy-plus command: `{cmd}`"
        );
    }
}

#[test]
fn read_only_echo_and_date_strict_allowlist_and_fail_closed_guards() {
    let ws_dir = tempfile::tempdir().expect("echo/date read-only workspace");
    let ws_str = ws_dir.path().to_str().unwrap();

    let allowed_commands = [
        "echo",
        "echo test-1",
        "echo -n hello",
        "echo -n ok",
        "echo -E hello world",
        "echo -n -E literal",
        "echo test-1; echo test-2 | wc -w && date -u",
        "date",
        "date -u",
        "date --utc",
        "date --universal",
        "date -R",
        "date --rfc-email",
        "date --rfc-2822",
        "date -I",
        "date --iso-8601",
        "date --iso-8601=date",
        "date --iso-8601=hours",
        "date --iso-8601=minutes",
        "date --iso-8601=seconds",
        "date --iso-8601=ns",
        "date --rfc-3339=date",
        "date --rfc-3339=seconds",
        "date --rfc-3339=ns",
        "date -u +%Y-%m-%dT%H:%M:%SZ",
        "date +%Y-%m-%d",
    ];
    for cmd in allowed_commands {
        assert!(
            is_safe_read_only_shell_command(cmd, Some(ws_str)),
            "expected read-only echo/date command to be ALLOWED: `{cmd}`"
        );
        assert!(
            !is_safe_read_only_shell_command(cmd, None),
            "expected read-only echo/date command to FAIL CLOSED without workspace_root: `{cmd}`"
        );
        let acp_ok = json!({
            "sessionId": "acp_echo_date_ok",
            "toolCall": {
                "sessionUpdate": "tool_call",
                "name": "run_command",
                "kind": "execute",
                "rawInput": {
                    "CommandLine": cmd,
                    "Cwd": ws_str
                }
            }
        });
        assert!(
            is_safe_read_only_acp_permission_request(
                &acp_ok,
                "execute",
                RuntimeKind::Antigravity,
                Some(ws_str),
            ),
            "ACP must allow safe echo/date command: `{cmd}`"
        );
    }

    // Codex `/bin/bash -lc` wrapped pipeline with `echo`, `wc -w`, and `date -u`.
    let codex_wrapped_str = json!({
        "kind": "command",
        "command": "/bin/bash -lc 'echo test-1; echo test-2 | wc -w && date -u'",
        "cwd": ws_str,
        "commandActions": [
            { "type": "unknown", "command": "echo test-1" },
            { "type": "unknown", "command": "echo test-2" },
            { "type": "unknown", "command": "wc -w" },
            { "type": "unknown", "command": "date -u" }
        ],
        "availableDecisions": ["accept", "cancel"]
    });
    assert!(is_safe_read_only_codex_command_approval(
        &codex_wrapped_str,
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_codex_command_approval(
        &codex_wrapped_str,
        None
    ));

    let codex_wrapped_argv = json!({
        "kind": "command",
        "command": [
            "/bin/bash",
            "-lc",
            "echo test-1; echo test-2 | wc -w && date -u"
        ],
        "cwd": ws_str,
        "availableDecisions": ["accept", "cancel"]
    });
    assert!(is_safe_read_only_codex_command_approval(
        &codex_wrapped_argv,
        Some(ws_str)
    ));

    let rejected_commands = [
        // POSIX/BSD clock-setting positional operands and `--` bypass attempts
        "date 01010000",
        "date -- 01010000",
        "date -u 01010000",
        "date -- +%Y",
        // Clock-setting, file-reading, stat, and date-parsing flags
        "date -s \"2026-01-01\"",
        "date --set=\"2026-01-01\"",
        "date -f /etc/passwd",
        "date --file=/etc/passwd",
        "date -r /etc/passwd",
        "date --reference=/etc/passwd",
        "date -d tomorrow",
        "date --date=tomorrow",
        // Invalid flag values and ordering / duplicate format operands
        "date --iso-8601=bad",
        "date --rfc-3339=bad",
        "date -uI",
        "date +%Y -u",
        "date +%Y +%m",
        "date +%Y --",
        "date '+%Y;id'",
        // Unbounded strftime field-width padding DoS and malformed directives
        "date +%999999999Y",
        "date +%2147483647Y",
        "date +%0999999999Y",
        "date +%33Y",
        "date +%",
        "date +%::::z",
        // Unsafe echo redirections, expansions, and flags
        "echo hi > out.txt",
        "echo hi >> out.txt",
        "echo $HOME",
        "echo $SECRET",
        "echo \"$HOME\"",
        "echo $(id)",
        "echo ${HOME}",
        "echo `id`",
        "echo -e hello",
        "echo -ne hello",
        "echo -en hello",
        "echo -- hello",
        "echo hello -n",
        "echo 'a;b'",
    ];
    for cmd in rejected_commands {
        assert!(
            !is_safe_read_only_shell_command(cmd, Some(ws_str)),
            "expected unsafe echo/date command to FAIL CLOSED: `{cmd}`"
        );
        let acp_bad = json!({
            "sessionId": "acp_echo_date_bad",
            "toolCall": {
                "sessionUpdate": "tool_call",
                "name": "run_command",
                "kind": "execute",
                "rawInput": {
                    "CommandLine": cmd,
                    "Cwd": ws_str
                }
            }
        });
        assert!(
            !is_safe_read_only_acp_permission_request(
                &acp_bad,
                "execute",
                RuntimeKind::Antigravity,
                Some(ws_str),
            ),
            "ACP MUST reject unsafe echo/date command: `{cmd}`"
        );
        let codex_bad = json!({
            "kind": "command",
            "command": ["/bin/bash", "-lc", cmd],
            "cwd": ws_str,
            "availableDecisions": ["accept", "cancel"]
        });
        assert!(
            !is_safe_read_only_codex_command_approval(&codex_bad, Some(ws_str)),
            "Codex MUST reject unsafe echo/date command: `{cmd}`"
        );
    }

    // Direct argv length and printable-ASCII bounds checks.
    let long_echo = "a".repeat(1025);
    assert!(!is_safe_read_only_shell_argv(
        &["echo".into(), long_echo],
        Some(ws_str)
    ));
    let max_echo = "a".repeat(1024);
    assert!(is_safe_read_only_shell_argv(
        &["echo".into(), max_echo],
        Some(ws_str)
    ));

    let long_date_fmt = format!("+{}", "Y".repeat(128));
    assert!(!is_safe_read_only_shell_argv(
        &["date".into(), long_date_fmt],
        Some(ws_str)
    ));
    let max_date_fmt = format!("+{}", "Y".repeat(127));
    assert!(is_safe_read_only_shell_argv(
        &["date".into(), max_date_fmt],
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_shell_argv(
        &["date".into(), "+%Y\t%m".into()],
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_shell_argv(
        &["date".into(), "+%Yé".into()],
        Some(ws_str)
    ));
    // Valid bounded strftime widths/modifiers remain permitted.
    assert!(is_safe_read_only_shell_argv(
        &[
            "date".into(),
            "-u".into(),
            "+%04Y-%02m-%02dT%H:%M:%S.%9N%::z".into()
        ],
        Some(ws_str)
    ));
    // Cumulative width budget across repeated directives fails closed.
    assert!(!is_safe_read_only_shell_argv(
        &[
            "date".into(),
            "+%32Y%32Y%32Y%32Y%32Y%32Y%32Y%32Y%32Y".into()
        ],
        Some(ws_str)
    ));
    // Echo rejects Unicode C1 control characters and cumulative arg/byte overflow.
    assert!(!is_safe_read_only_shell_argv(
        &["echo".into(), "hi\u{009b}31m".into()],
        Some(ws_str)
    ));
    assert!(!is_safe_read_only_shell_argv(
        &["echo".into(), "hi\u{009d}0;title".into()],
        Some(ws_str)
    ));
    let mut too_many_args = vec!["echo".to_string()];
    too_many_args.extend(std::iter::repeat_n("x".to_string(), 65));
    assert!(!is_safe_read_only_shell_argv(&too_many_args, Some(ws_str)));
    let too_many_bytes = vec![
        "echo".to_string(),
        "a".repeat(1024),
        "b".repeat(1024),
        "c".repeat(1024),
        "d".repeat(1024),
        "e".to_string(),
    ];
    assert!(!is_safe_read_only_shell_argv(&too_many_bytes, Some(ws_str)));
}
