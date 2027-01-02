//! Tests for configuration, diagnostics, watermarks, and agent session probes.

use std::collections::HashMap;
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};

use super::auth::LinearAuth;
use super::catchup::{
    AgentActivityAckResult, AgentSessionSchemaReport, CatchUpProbeResult, IntrospectedField,
    SchemaIntrospectionReport,
};
use super::client::{AgentSubscriptionProbeResult, WebSocketProbeResult};
use super::config::{DEFAULT_LINEAR_HTTP_URL, DEFAULT_LINEAR_WS_URL, LinearSubscriptionConfig};
use super::diagnostics::{build_safe_env_filter, redact_secret_occurrences};
use super::error::LinearSyncError;
use super::events::{EventSource, NormalizedLinearEvent, ResourceKind};
use super::gates::evaluate_agent_session_gate;
use super::latency::AgentSessionLatencyMeasurement;
use super::protocol::GRAPHQL_TRANSPORT_WS_PROTOCOL;
use super::watermarks::{ResourceWatermarks, WatermarkTracker};

#[test]
fn config_debug_and_redaction_never_leak_api_keys() {
    let mut env = HashMap::new();
    env.insert("LINEAR_API_KEY".into(), "lin_api_top_secret_12345".into());
    let cfg = LinearSubscriptionConfig::from_map(&env).expect("valid config");

    let debug = format!("{cfg:?}");
    assert!(!debug.contains("lin_api_top_secret_12345"));
    assert!(debug.contains("[REDACTED]"));

    let scrubbed = redact_secret_occurrences(
        "failed with Authorization: lin_api_top_secret_12345 and lin_oauth_other_999",
        cfg.auth.raw_secret(),
    );
    assert!(!scrubbed.contains("lin_api_top_secret_12345"));
    assert!(!scrubbed.contains("lin_oauth_other_999"));
    assert_eq!(
        scrubbed,
        "failed with Authorization: [REDACTED] and [REDACTED]"
    );
}

#[test]
fn watermark_tracker_is_strictly_monotonic() {
    let t1 = DateTime::parse_from_rfc3339("2026-06-01T10:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let t2 = DateTime::parse_from_rfc3339("2026-06-01T10:05:00Z")
        .unwrap()
        .with_timezone(&Utc);

    let mut tracker = WatermarkTracker::default();
    tracker.observe(t2);
    tracker.observe(t1);
    assert_eq!(tracker.current(), Some(t2));
}

#[test]
fn rejects_invalid_url_schemes_and_missing_key() {
    assert!(matches!(
        LinearSubscriptionConfig::from_map(&HashMap::new()),
        Err(LinearSyncError::MissingCredential("LINEAR_API_KEY"))
    ));

    let mut env = HashMap::new();
    env.insert("LINEAR_API_KEY".into(), "lin_api_test".into());
    env.insert(
        "LINEAR_WS_URL".into(),
        "https://api.linear.app/graphql".into(),
    );
    assert!(matches!(
        LinearSubscriptionConfig::from_map(&env),
        Err(LinearSyncError::InvalidEndpoint {
            field: "LINEAR_WS_URL",
            ..
        })
    ));
}

#[test]
fn rejects_plaintext_remote_urls_but_allows_loopback() {
    let mut cfg =
        LinearSubscriptionConfig::new(LinearAuth::personal_api_key("lin_api_test")).unwrap();

    cfg.http_url = "http://api.linear.app/graphql".into();
    assert!(matches!(
        cfg.validate(),
        Err(LinearSyncError::InvalidEndpoint {
            field: "LINEAR_GRAPHQL_URL",
            ..
        })
    ));

    cfg.http_url = DEFAULT_LINEAR_HTTP_URL.into();
    cfg.ws_url = "ws://api.linear.app/graphql".into();
    assert!(matches!(
        cfg.validate(),
        Err(LinearSyncError::InvalidEndpoint {
            field: "LINEAR_WS_URL",
            ..
        })
    ));

    for (http_url, ws_url) in [
        (
            "http://127.0.0.1:8080/graphql",
            "ws://127.0.0.1:8080/graphql",
        ),
        (
            "http://localhost:8080/graphql",
            "ws://localhost:8080/graphql",
        ),
        ("http://[::1]:8080/graphql", "ws://[::1]:8080/graphql"),
    ] {
        cfg.http_url = http_url.into();
        cfg.ws_url = ws_url.into();
        cfg.validate().expect("loopback plaintext URLs are allowed");
    }
}

#[test]
fn rejects_zero_durations_in_config_validation() {
    let base = LinearSubscriptionConfig::new(LinearAuth::personal_api_key("lin_api_test")).unwrap();

    let mut c1 = base.clone();
    c1.handshake_timeout = Duration::ZERO;
    assert!(matches!(
        c1.validate(),
        Err(LinearSyncError::InvalidConfig {
            field: "handshake_timeout",
            ..
        })
    ));

    let mut c2 = base.clone();
    c2.keepalive_interval = Duration::ZERO;
    assert!(matches!(
        c2.validate(),
        Err(LinearSyncError::InvalidConfig {
            field: "keepalive_interval",
            ..
        })
    ));

    let mut c3 = base.clone();
    c3.keepalive_timeout = Duration::ZERO;
    assert!(matches!(
        c3.validate(),
        Err(LinearSyncError::InvalidConfig {
            field: "keepalive_timeout",
            ..
        })
    ));

    let mut c4 = base;
    c4.http_timeout = Duration::ZERO;
    assert!(matches!(
        c4.validate(),
        Err(LinearSyncError::InvalidConfig {
            field: "http_timeout",
            ..
        })
    ));
}

#[test]
fn safe_env_filter_caps_transport_crates_even_under_trace() {
    use std::sync::{Arc, Mutex};
    use tracing_subscriber::Layer;
    use tracing_subscriber::layer::SubscriberExt;

    #[derive(Clone, Default)]
    struct CaptureLayer(Arc<Mutex<Vec<(String, tracing::Level)>>>);

    impl<S: tracing::Subscriber> Layer<S> for CaptureLayer {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let meta = event.metadata();
            self.0
                .lock()
                .unwrap()
                .push((meta.target().to_string(), *meta.level()));
        }
    }

    let filter = build_safe_env_filter(
        Some(
            "trace,tungstenite=trace,tungstenite:=trace,tokio_tungstenite::tls=debug,reqwest=trace,hyper=debug",
        ),
        "info",
    );
    let rendered = filter.to_string();
    assert!(rendered.contains("tungstenite=warn"), "filter: {rendered}");
    assert!(
        !rendered.contains("tungstenite:=trace"),
        "filter: {rendered}"
    );

    let captured = CaptureLayer::default();
    let subscriber = tracing_subscriber::registry()
        .with(filter)
        .with(captured.clone());
    tracing::subscriber::with_default(subscriber, || {
        tracing::trace!(target: "tungstenite::protocol", "redacted handshake");
        tracing::debug!(target: "tokio_tungstenite::tls", "redacted tls");
        tracing::info!(target: "reqwest::connect", "redacted http");
        tracing::warn!(target: "tungstenite::protocol", "real warning");
        tracing::trace!(target: "dispatch_server::test", "app trace");
    });

    let events = captured.0.lock().unwrap();
    assert!(
        !events
            .iter()
            .any(|(t, lvl)| t == "tungstenite::protocol" && *lvl > tracing::Level::WARN),
        "unexpected transport trace/debug/info event: {events:?}"
    );
    assert!(
        !events
            .iter()
            .any(|(t, _)| t == "tokio_tungstenite::tls" || t == "reqwest::connect"),
        "unexpected transport event: {events:?}"
    );
    assert!(
        events
            .iter()
            .any(|(t, lvl)| t == "tungstenite::protocol" && *lvl == tracing::Level::WARN)
    );
    assert!(
        events
            .iter()
            .any(|(t, lvl)| t == "dispatch_server::test" && *lvl == tracing::Level::TRACE)
    );
}

#[test]
fn resource_watermarks_preserve_floor_and_prevent_cross_resource_skip() {
    let t1 = DateTime::parse_from_rfc3339("2026-06-01T10:00:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let t2 = DateTime::parse_from_rfc3339("2026-06-01T10:01:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let t3 = DateTime::parse_from_rfc3339("2026-06-01T10:05:00Z")
        .unwrap()
        .with_timezone(&Utc);

    let mut live = ResourceWatermarks::default();
    live.observe(ResourceKind::Comment, t2);
    live.observe(ResourceKind::Issue, t3);

    assert_eq!(live.effective_for(ResourceKind::Issue), Some(t3));
    assert_eq!(live.effective_for(ResourceKind::Comment), Some(t2));
    // Unseen resource falls back to minimum observed across siblings.
    assert_eq!(live.effective_for(ResourceKind::Project), Some(t2));

    let mut pending = ResourceWatermarks {
        issues: Some(t1),
        ..Default::default()
    };
    pending.merge_floor(&live);
    // Existing unrecovered floor t1 for issues is NOT overwritten by newer t3.
    assert_eq!(pending.issues, Some(t1));
    assert_eq!(pending.comments, Some(t2));
    assert_eq!(pending.projects, Some(t2));
}

#[test]
fn oauth_bearer_normalizes_prefix_and_redacts_in_debug_and_errors() {
    let auth_raw = LinearAuth::oauth_bearer("opaque_app_token_xyz987");
    assert_eq!(auth_raw.auth_mode(), "oauth_bearer");
    assert_eq!(auth_raw.credential_env_key(), "LINEAR_OAUTH_TOKEN");
    assert_eq!(auth_raw.raw_secret(), "opaque_app_token_xyz987");
    assert_eq!(
        auth_raw.authorization_header_value(),
        "Bearer opaque_app_token_xyz987"
    );

    let auth_prefixed = LinearAuth::oauth_bearer("  Bearer   opaque_app_token_xyz987  ");
    assert_eq!(auth_prefixed.raw_secret(), "opaque_app_token_xyz987");
    assert_eq!(
        auth_prefixed.authorization_header_value(),
        "Bearer opaque_app_token_xyz987"
    );

    let debug = format!("{auth_prefixed:?}");
    assert!(!debug.contains("opaque_app_token_xyz987"));
    assert!(debug.contains("OAuthBearer(\"[REDACTED]\")"));

    let mut env = HashMap::new();
    env.insert(
        "LINEAR_OAUTH_TOKEN".into(),
        "Bearer opaque_app_token_xyz987".into(),
    );
    env.insert("LINEAR_API_KEY".into(), "lin_api_fallback".into());
    let cfg = LinearSubscriptionConfig::from_map(&env).expect("valid oauth config");
    assert_eq!(cfg.auth.auth_mode(), "oauth_bearer");
    assert_eq!(cfg.auth.raw_secret(), "opaque_app_token_xyz987");

    let scrubbed = redact_secret_occurrences(
        "upstream rejected Authorization: Bearer other_random_jwt.123.456 and Bearer opaque_app_token_xyz987",
        cfg.auth.raw_secret(),
    );
    assert!(!scrubbed.contains("other_random_jwt"));
    assert!(!scrubbed.contains("opaque_app_token_xyz987"));
    assert_eq!(
        scrubbed,
        "upstream rejected Authorization: Bearer [REDACTED] and Bearer [REDACTED]"
    );

    // RFC 9110 tab OWS, direct newlines, HTTP obs-fold (`CRLF` + space), consecutive empty
    // `Bearer` markers, and dotted/suffixed `lin_oauth_` tokens must all redact completely.
    let tab_and_dotted = redact_secret_occurrences(
        "headers: Bearer\topaque_tab_secret.999 and Bearer\nopaque_direct_nl.jwt and Bearer\r\n opaque_obs_fold.jwt and Bearer \nBearer eyJ.opaque_after_empty and Bearer lin_oauth_abc.def.ghi and Bearer lin_oauth_foo/bar+baz=123",
        "",
    );
    assert!(!tab_and_dotted.contains("opaque_tab_secret"));
    assert!(!tab_and_dotted.contains("opaque_direct_nl"));
    assert!(!tab_and_dotted.contains("opaque_obs_fold"));
    assert!(!tab_and_dotted.contains("opaque_after_empty"));
    assert!(!tab_and_dotted.contains(".def.ghi"));
    assert!(!tab_and_dotted.contains("/bar+baz=123"));
    assert_eq!(
        tab_and_dotted,
        "headers: Bearer\t[REDACTED] and Bearer\n[REDACTED] and Bearer\r\n [REDACTED] and Bearer \nBearer [REDACTED] and Bearer [REDACTED] and Bearer [REDACTED]"
    );

    let empty_oauth = LinearSubscriptionConfig::new(LinearAuth::oauth_bearer("Bearer   "));
    assert!(matches!(
        empty_oauth,
        Err(LinearSyncError::MissingCredential("LINEAR_OAUTH_TOKEN"))
    ));

    // Multi-line or header-invalid tokens fail fast in `LinearSubscriptionConfig::validate()`.
    let multiline_oauth =
        LinearSubscriptionConfig::new(LinearAuth::oauth_bearer("tok_line1\ntok_line2"));
    assert!(matches!(
        multiline_oauth,
        Err(LinearSyncError::InvalidConfig {
            field: "LINEAR_OAUTH_TOKEN",
            ..
        })
    ));
}

#[test]
fn agent_session_gate_and_sla_measurement_evaluate_pass_and_fail_conditions() {
    let base_schema = SchemaIntrospectionReport {
        http_status: 200,
        latency_ms: 42,
        viewer_authenticated: true,
        query_type_name: Some("Query".into()),
        mutation_type_name: Some("Mutation".into()),
        subscription_type_name: Some("Subscription".into()),
        subscription_fields: vec![
            IntrospectedField {
                name: "agentSessionCreated".into(),
                description: None,
                return_type: "AgentSession".into(),
                arg_names: vec![],
            },
            IntrospectedField {
                name: "agentSessionPrompted".into(),
                description: None,
                return_type: "AgentSession".into(),
                arg_names: vec![],
            },
        ],
        subscription_object_type_kind: Some("OBJECT".into()),
        subscription_object_field_names: vec![],
        graphql_errors: vec![],
    };
    let agent_schema = AgentSessionSchemaReport {
        viewer_is_app: Some(true),
        agent_subscription_fields: base_schema.subscription_fields.clone(),
        agent_query_fields: vec![],
        agent_mutation_fields: vec![],
        agent_session_type_fields: vec!["id".into(), "status".into()],
        agent_activity_type_fields: vec!["id".into(), "ephemeral".into()],
        graphql_errors: vec![],
    };
    let ws_ok = WebSocketProbeResult {
        ws_url: DEFAULT_LINEAR_WS_URL.into(),
        requested_subprotocol: GRAPHQL_TRANSPORT_WS_PROTOCOL.into(),
        upgrade_succeeded: true,
        http_status: Some(101),
        negotiated_subprotocol: Some(GRAPHQL_TRANSPORT_WS_PROTOCOL.into()),
        response_headers: std::collections::BTreeMap::new(),
        connection_ack_received: true,
        handshake_latency_ms: Some(120),
        keepalive_pong_received: true,
        keepalive_rtt_ms: Some(40),
        subscribe_accepted: Some(true),
        subscribe_error: None,
        response_body_snippet: None,
        error: None,
    };
    let accepted = vec![
        AgentSubscriptionProbeResult {
            field_name: "agentSessionCreated".into(),
            operation_id: "agent-session-created".into(),
            accepted: true,
            error: None,
        },
        AgentSubscriptionProbeResult {
            field_name: "agentSessionPrompted".into(),
            operation_id: "agent-session-prompted".into(),
            accepted: true,
            error: None,
        },
    ];
    let (pass, summary) =
        evaluate_agent_session_gate(&base_schema, &agent_schema, &ws_ok, &accepted, None);
    assert!(pass, "expected pass, got {summary:?}");
    assert!(summary.is_none());

    // Non-app viewers (Personal API key or `actor=user` OAuth) must fail the gate.
    let mut user_schema = agent_schema.clone();
    user_schema.viewer_is_app = Some(false);
    let (pass, summary) =
        evaluate_agent_session_gate(&base_schema, &user_schema, &ws_ok, &accepted, None);
    assert!(!pass);
    assert!(summary.as_deref().is_some_and(|s| s.contains("actor=app")));

    // Non-empty `agent_schema.graphql_errors` must fail closed.
    let mut errored_schema = agent_schema.clone();
    errored_schema
        .graphql_errors
        .push("complexity limit exceeded".into());
    let (pass, summary) =
        evaluate_agent_session_gate(&base_schema, &errored_schema, &ws_ok, &accepted, None);
    assert!(!pass);
    assert!(
        summary
            .as_deref()
            .is_some_and(|s| s.contains("complexity limit exceeded"))
    );

    // Failed optional `agent_session_catchup` must fail closed when requested.
    let failed_catchup = CatchUpProbeResult {
        succeeded: false,
        latency_ms: 10,
        since: Utc::now(),
        recovered_count: 0,
        sample_shapes: vec![],
        error: Some("agentSessions forbidden".into()),
    };
    let (pass, summary) = evaluate_agent_session_gate(
        &base_schema,
        &agent_schema,
        &ws_ok,
        &accepted,
        Some(&failed_catchup),
    );
    assert!(!pass);
    assert!(
        summary
            .as_deref()
            .is_some_and(|s| s.contains("agentSessions forbidden"))
    );

    let rejected_created_only_updated_accepted = vec![
        AgentSubscriptionProbeResult {
            field_name: "agentSessionCreated".into(),
            operation_id: "agent-session-created".into(),
            accepted: false,
            error: Some("Forbidden".into()),
        },
        AgentSubscriptionProbeResult {
            field_name: "agentSessionUpdated".into(),
            operation_id: "agent-session-updated".into(),
            accepted: true,
            error: None,
        },
    ];
    let (pass, summary) = evaluate_agent_session_gate(
        &base_schema,
        &agent_schema,
        &ws_ok,
        &rejected_created_only_updated_accepted,
        None,
    );
    assert!(!pass);
    assert!(
        summary
            .as_deref()
            .is_some_and(|s| s.contains("agentSessionCreated") && s.contains("Forbidden"))
    );

    let created = DateTime::parse_from_rfc3339("2026-06-01T10:00:00.000Z")
        .unwrap()
        .with_timezone(&Utc);
    let updated = created + ChronoDuration::milliseconds(40);
    let observed = created + ChronoDuration::milliseconds(85);
    let event = NormalizedLinearEvent {
        dedupe_key: NormalizedLinearEvent::build_dedupe_key(
            ResourceKind::AgentSession,
            "as-1",
            updated,
        ),
        resource: ResourceKind::AgentSession,
        action: "create".into(),
        entity_id: "as-1".into(),
        created_at: Some(created),
        updated_at: updated,
        has_server_timestamp: true,
        has_updated_at: true,
        observed_at: observed,
        source: EventSource::Subscription,
        field_shape: vec!["createdAt".into(), "id".into(), "status".into()],
        issue: None,
        comment: None,
        agent_session: None,
    };
    let mut measurement = AgentSessionLatencyMeasurement::from_event(&event);
    // Creation SLA measures elapsed time from `created_at` even when `updated_at` is later.
    assert_eq!(measurement.event_timestamp, created);
    assert_eq!(measurement.delivery_latency_ms, 85);
    assert!(measurement.within_10s_sla);
    measurement.record_ack_success(&AgentActivityAckResult {
        success: true,
        rpc_latency_ms: 140,
        completed_at: observed + ChronoDuration::milliseconds(140),
        created_at: Some(observed + ChronoDuration::milliseconds(100)),
    });
    // Uses authoritative server-to-server `ack.created_at - event.created_at` (185 ms),
    // keeping local `completed_at - event.created_at` (225 ms) as diagnostic.
    assert_eq!(measurement.end_to_end_ack_ms, Some(185));
    assert_eq!(measurement.local_end_to_end_ack_ms, Some(225));
    assert!(measurement.ack_latency_server_anchored);
    assert!(!measurement.ack_clock_skew_negative);
    assert_eq!(measurement.ack_within_2s_target, Some(true));
    assert_eq!(measurement.ack_within_10s_sla, Some(true));

    // Lagging host clock (`completed_at < event.created_at`): without server `ack.created_at`,
    // negative local latency fails closed instead of falsely passing the 2s/10s SLA.
    let mut skewed = AgentSessionLatencyMeasurement::from_event(&event);
    skewed.record_ack_success(&AgentActivityAckResult {
        success: true,
        rpc_latency_ms: 50,
        completed_at: created - ChronoDuration::milliseconds(300),
        created_at: None,
    });
    assert!(!skewed.ack_latency_server_anchored);
    assert!(skewed.ack_clock_skew_negative);
    assert_eq!(skewed.end_to_end_ack_ms, Some(-300));
    assert_eq!(skewed.ack_within_2s_target, Some(false));
    assert_eq!(skewed.ack_within_10s_sla, Some(false));

    // Negative delivery clock skew (`observed_at < created_at`) also flags skew & fails closed.
    let mut skewed_delivery_evt = event.clone();
    skewed_delivery_evt.observed_at = created - ChronoDuration::milliseconds(200);
    let skewed_delivery = AgentSessionLatencyMeasurement::from_event(&skewed_delivery_evt);
    assert!(skewed_delivery.delivery_clock_skew_negative);
    assert!(!skewed_delivery.within_10s_sla);

    let mut update_event = event.clone();
    update_event.action = "update".into();
    let update_measurement = AgentSessionLatencyMeasurement::from_event(&update_event);
    assert!(update_measurement.has_authoritative_timestamp);
    assert_eq!(update_measurement.event_timestamp, updated);
    assert_eq!(update_measurement.delivery_latency_ms, 45);

    let mut unanchored_update = update_event;
    unanchored_update.has_server_timestamp = false;
    unanchored_update.updated_at = observed;
    let unanchored_update_measurement =
        AgentSessionLatencyMeasurement::from_event(&unanchored_update);
    assert!(!unanchored_update_measurement.has_authoritative_timestamp);
    assert!(!unanchored_update_measurement.within_10s_sla);

    // A creation event missing `created_at` (e.g. from a custom subscription query omitting
    // `createdAt`) must fail closed on creation SLA booleans even if ack succeeds quickly.
    let mut missing_created = event;
    missing_created.created_at = None;
    missing_created.updated_at = observed;
    let mut unanchored = AgentSessionLatencyMeasurement::from_event(&missing_created);
    assert!(!unanchored.has_authoritative_timestamp);
    assert_eq!(unanchored.delivery_latency_ms, 0);
    assert!(!unanchored.within_10s_sla);
    unanchored.record_ack_success(&AgentActivityAckResult {
        success: true,
        rpc_latency_ms: 50,
        completed_at: observed + ChronoDuration::milliseconds(50),
        created_at: None,
    });
    assert_eq!(unanchored.ack_succeeded, Some(true));
    assert_eq!(unanchored.ack_rpc_latency_ms, Some(50));
    assert_eq!(unanchored.ack_within_2s_target, Some(false));
    assert_eq!(unanchored.ack_within_10s_sla, Some(false));
}
