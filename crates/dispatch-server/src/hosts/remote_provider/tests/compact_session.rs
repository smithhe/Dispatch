use std::time::Duration;

use chrono::Utc;
use dispatch_core::{AgentId, ChatSessionId, HostId, OrgId, RuntimeKind};

use crate::hosts::protocol::{
    HostRpcErrorCode, HostRpcRequest, HostRpcResult, InstalledRuntimesSummary, TunnelFrame,
};
use crate::hosts::registry::{HostNativeCompactSupport, HostRegistry, LiveHostMetadata};
use crate::runtime::{ChatProviderError, ChatSessionCompactRequest, HarnessProvider};

use super::super::{RemoteHostHarnessProvider, RemoteHostProviderConfig};

#[tokio::test]
async fn remote_host_compact_session_short_circuits_acp_and_maps_mixed_version_errors() {
    let registry = HostRegistry::new();
    let org_id = OrgId::new("org_test_remote_cmp").unwrap();
    let host_id = HostId::new("host_test_remote_cmp").unwrap();
    let now = Utc::now();
    let mut registered = registry.register_connection(
        host_id.clone(),
        LiveHostMetadata {
            org_id: org_id.clone(),
            hostname: Some("worker".to_string()),
            os: Some("linux".to_string()),
            arch: Some("x86_64".to_string()),
            daemon_version: Some("0.1.0".to_string()),
            installed_runtimes: InstalledRuntimesSummary::default(),
            supports_native_compact_rpc: Some(true),
            connected_at: now,
            last_seen_at: now,
        },
    );
    let conn_id = registered.connection_id;

    // 1. Remote Antigravity ACP agent short-circuits without sending ANY tunnel RPC frame.
    let acp_provider = RemoteHostHarnessProvider::new(
        RemoteHostProviderConfig {
            host_id: host_id.clone(),
            host_name: "Worker".to_string(),
            agent_id: AgentId::new("agent_remote_acp").unwrap(),
            runtime_kind: RuntimeKind::Antigravity,
            mode: "local_acp".to_string(),
            binary_path: None,
            ws_url: None,
            api_base_url: None,
            api_secret: None,
        },
        registry.clone(),
    );
    assert!(!acp_provider.capabilities().supports_native_compact);
    let acp_err = acp_provider
        .compact_session(ChatSessionCompactRequest {
            org_id: org_id.clone(),
            session_id: ChatSessionId::new("cses_acp_sc").unwrap(),
            existing_handle: serde_json::json!({ "session_id": "acp_1" }),
            working_directory: None,
            timeout: Duration::from_secs(5),
        })
        .await
        .expect_err("remote ACP must short-circuit with UnsupportedCapability");
    assert_eq!(
        acp_err,
        ChatProviderError::UnsupportedCapability("compact_session")
    );
    assert!(
        registered.outbound_rx.try_recv().is_err(),
        "remote ACP short-circuit must not send any tunnel frame"
    );

    // 2. Remote Codex agent maps mixed-version BadRequest ("unknown variant `session_native_compact`")
    //    to UnsupportedCapability and HandleExpired to HandleExpired.
    let codex_provider = RemoteHostHarnessProvider::new(
        RemoteHostProviderConfig {
            host_id: host_id.clone(),
            host_name: "Worker".to_string(),
            agent_id: AgentId::new("agent_remote_codex").unwrap(),
            runtime_kind: RuntimeKind::Codex,
            mode: "managed_local".to_string(),
            binary_path: None,
            ws_url: None,
            api_base_url: None,
            api_secret: None,
        },
        registry.clone(),
    );
    assert!(codex_provider.capabilities().supports_native_compact);

    let cp1 = codex_provider.clone();
    let org1 = org_id.clone();
    let h1 = tokio::spawn(async move {
        cp1.compact_session(ChatSessionCompactRequest {
            org_id: org1,
            session_id: ChatSessionId::new("cses_codex_mv").unwrap(),
            existing_handle: serde_json::json!({ "thread_id": "thr_1" }),
            working_directory: None,
            timeout: Duration::from_secs(5),
        })
        .await
    });
    let req1_id = match tokio::time::timeout(Duration::from_secs(2), registered.outbound_rx.recv())
        .await
        .unwrap()
        .unwrap()
    {
        TunnelFrame::RpcRequest {
            request_id,
            payload,
        } => {
            assert!(matches!(
                payload,
                HostRpcRequest::SessionNativeCompact { .. }
            ));
            request_id
        }
        other => panic!("expected RpcRequest::SessionNativeCompact, got {other:?}"),
    };
    registry
        .handle_inbound_frame(
            &host_id,
            conn_id,
            TunnelFrame::RpcResponse {
                request_id: req1_id,
                result: HostRpcResult::Err {
                    code: HostRpcErrorCode::BadRequest,
                    message: "unknown variant `session_native_compact`, expected one of ..."
                        .to_string(),
                    partial_text: None,
                    retryable: false,
                },
            },
        )
        .await;
    assert_eq!(
        h1.await.unwrap().unwrap_err(),
        ChatProviderError::UnsupportedCapability("compact_session")
    );

    let cp2 = codex_provider.clone();
    let h2 = tokio::spawn(async move {
        cp2.compact_session(ChatSessionCompactRequest {
            org_id,
            session_id: ChatSessionId::new("cses_codex_exp").unwrap(),
            existing_handle: serde_json::json!({ "thread_id": "thr_2" }),
            working_directory: None,
            timeout: Duration::from_secs(5),
        })
        .await
    });
    let req2_id = match tokio::time::timeout(Duration::from_secs(2), registered.outbound_rx.recv())
        .await
        .unwrap()
        .unwrap()
    {
        TunnelFrame::RpcRequest { request_id, .. } => request_id,
        other => panic!("expected RpcRequest, got {other:?}"),
    };
    registry
        .handle_inbound_frame(
            &host_id,
            conn_id,
            TunnelFrame::RpcResponse {
                request_id: req2_id,
                result: HostRpcResult::Err {
                    code: HostRpcErrorCode::HandleExpired,
                    message: "thread not found".to_string(),
                    partial_text: None,
                    retryable: true,
                },
            },
        )
        .await;
    assert!(matches!(
        h2.await.unwrap().unwrap_err(),
        ChatProviderError::HandleExpired { .. }
    ));

    // 3. An unrelated BadRequest mentioning `unknown variant` WITHOUT `session_native_compact`
    //    must stay fail-closed (`Unavailable`), NEVER mapping to `UnsupportedCapability`.
    let cp3 = codex_provider.clone();
    let org3 = OrgId::new("org_test_remote_cmp").unwrap();
    let h3 = tokio::spawn(async move {
        cp3.compact_session(ChatSessionCompactRequest {
            org_id: org3,
            session_id: ChatSessionId::new("cses_codex_other_badreq").unwrap(),
            existing_handle: serde_json::json!({ "thread_id": "thr_3" }),
            working_directory: None,
            timeout: Duration::from_secs(5),
        })
        .await
    });
    let req3_id = match tokio::time::timeout(Duration::from_secs(2), registered.outbound_rx.recv())
        .await
        .unwrap()
        .unwrap()
    {
        TunnelFrame::RpcRequest { request_id, .. } => request_id,
        other => panic!("expected RpcRequest, got {other:?}"),
    };
    registry
        .handle_inbound_frame(
            &host_id,
            conn_id,
            TunnelFrame::RpcResponse {
                request_id: req3_id,
                result: HostRpcResult::Err {
                    code: HostRpcErrorCode::BadRequest,
                    message: "unknown variant `other_field`, expected one of ...".to_string(),
                    partial_text: None,
                    retryable: false,
                },
            },
        )
        .await;
    let other_err = h3.await.unwrap().unwrap_err();
    assert!(
        matches!(
            other_err,
            ChatProviderError::Unavailable { ref reason, .. }
                if reason.contains("other_field")
        ),
        "unrelated BadRequest unknown variant must stay fail-closed as Unavailable, got {other_err:?}"
    );
}

#[tokio::test]
async fn remote_host_compact_session_negotiates_hello_capability_and_falls_back_in_zero_ms() {
    use crate::hosts::protocol::decode_tunnel_frame;
    use crate::hosts::registry::HostPresenceUpdate;

    let registry = HostRegistry::new();
    let org_id = OrgId::new("org_test_hello_cap").unwrap();
    let host_id = HostId::new("host_test_old_daemon").unwrap();
    let now = Utc::now();

    let provider = RemoteHostHarnessProvider::new(
        RemoteHostProviderConfig {
            host_id: host_id.clone(),
            host_name: "Legacy Worker".to_string(),
            agent_id: AgentId::new("agent_legacy_codex").unwrap(),
            runtime_kind: RuntimeKind::Codex,
            mode: "managed_local".to_string(),
            binary_path: None,
            ws_url: None,
            api_base_url: None,
            api_secret: None,
        },
        registry.clone(),
    );

    // 1. Offline host returns retryable Unavailable without hanging.
    assert_eq!(
        registry.host_supports_native_compact_rpc(&host_id),
        HostNativeCompactSupport::Offline
    );
    let offline_err = provider
        .compact_session(ChatSessionCompactRequest {
            org_id: org_id.clone(),
            session_id: ChatSessionId::new("cses_old_offline").unwrap(),
            existing_handle: serde_json::json!({ "thread_id": "thr_offline" }),
            working_directory: None,
            timeout: Duration::from_secs(60),
        })
        .await
        .expect_err("offline host must return Unavailable");
    assert!(matches!(
        offline_err,
        ChatProviderError::Unavailable {
            retryable: true,
            ..
        }
    ));

    // 2. Newly registered host awaiting `Hello` (`supports_native_compact_rpc: None`) MUST
    //    report `Handshaking` and return retryable `Unavailable` (NOT `UnsupportedCapability`),
    //    preserving the live Codex handle until capability negotiation completes.
    let mut registered = registry.register_connection(
        host_id.clone(),
        LiveHostMetadata {
            org_id: org_id.clone(),
            hostname: None,
            os: None,
            arch: None,
            daemon_version: None,
            installed_runtimes: InstalledRuntimesSummary::default(),
            supports_native_compact_rpc: None,
            connected_at: now,
            last_seen_at: now,
        },
    );
    assert_eq!(
        registry.host_supports_native_compact_rpc(&host_id),
        HostNativeCompactSupport::Handshaking
    );
    let handshaking_err = provider
        .compact_session(ChatSessionCompactRequest {
            org_id: org_id.clone(),
            session_id: ChatSessionId::new("cses_handshaking").unwrap(),
            existing_handle: serde_json::json!({ "thread_id": "thr_hs_1" }),
            working_directory: None,
            timeout: Duration::from_secs(60),
        })
        .await
        .expect_err("handshaking host awaiting Hello must return retryable Unavailable");
    assert!(
        matches!(
            handshaking_err,
            ChatProviderError::Unavailable {
                retryable: true,
                ..
            }
        ),
        "handshaking host must NOT fall back via UnsupportedCapability, got {handshaking_err:?}"
    );
    assert!(
        registered.outbound_rx.try_recv().is_err(),
        "must not send SessionNativeCompact frame while awaiting Hello"
    );

    // 3. Simulated older `dispatch-host` sends a `Hello` JSON frame omitting
    //    `supports_native_compact_rpc` -> defaults to `false`.
    let legacy_hello_json = serde_json::json!({
        "type": "hello",
        "host_id": host_id.as_str(),
        "hostname": "legacy-worker",
        "os": "linux",
        "arch": "x86_64",
        "daemon_version": "0.1.0",
        "installed_runtimes": { "codex": true, "antigravity": false, "cursor_cloud": false }
    })
    .to_string();
    let decoded = decode_tunnel_frame(&legacy_hello_json).expect("legacy Hello must decode");
    let (hostname, os, arch, daemon_version, installed_runtimes, supports_native_compact_rpc) =
        match decoded {
            TunnelFrame::Hello {
                hostname,
                os,
                arch,
                daemon_version,
                installed_runtimes,
                supports_native_compact_rpc,
                ..
            } => (
                hostname,
                os,
                arch,
                daemon_version,
                installed_runtimes,
                supports_native_compact_rpc,
            ),
            other => panic!("expected TunnelFrame::Hello, got {other:?}"),
        };
    assert!(
        !supports_native_compact_rpc,
        "legacy Hello omitting supports_native_compact_rpc must default to false"
    );

    registry.update_metadata(
        &host_id,
        registered.connection_id,
        HostPresenceUpdate {
            hostname,
            os,
            arch,
            daemon_version,
            installed_runtimes,
            supports_native_compact_rpc,
        },
    );
    assert_eq!(
        registry.host_supports_native_compact_rpc(&host_id),
        HostNativeCompactSupport::Unsupported
    );

    // 0ms immediate fallback: MUST return UnsupportedCapability("session_native_compact_rpc")
    // without sending ANY frame or waiting for the 60s timeout!
    let started = std::time::Instant::now();
    let err = provider
        .compact_session(ChatSessionCompactRequest {
            org_id,
            session_id: ChatSessionId::new("cses_old_daemon").unwrap(),
            existing_handle: serde_json::json!({ "thread_id": "thr_old_1" }),
            working_directory: None,
            timeout: Duration::from_secs(60),
        })
        .await
        .expect_err("legacy daemon must immediately fail with UnsupportedCapability");
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "legacy daemon fallback must be immediate, took {:?}",
        started.elapsed()
    );
    assert_eq!(
        err,
        ChatProviderError::UnsupportedCapability("session_native_compact_rpc")
    );
    assert!(
        registered.outbound_rx.try_recv().is_err(),
        "must not send SessionNativeCompact frame to older daemon"
    );
}
