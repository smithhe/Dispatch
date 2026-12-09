use std::collections::HashMap;
use std::sync::Arc;

use axum::Router;
use axum::body::Bytes;
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::{post, put};
use chrono::{DateTime, TimeDelta, Utc};
use dispatch_core::{
    ConfigError, ExecutionId, GoalId, ObjectStoreConfig, OrgId, ProjectId, Sha256Digest, TicketId,
};
use dispatch_server::storage::{
    ArtifactKind, ArtifactPayload, ArtifactRetentionClass, ArtifactScope, ArtifactStore,
    ArtifactStoreOptions, PutArtifactRequest, REDACTED_PLACEHOLDER, RedactionCategory,
    RedactionError, Redactor, StorageError, compute_sha256_digest,
};
use serde_json::json;
use tempfile::TempDir;
use tokio::net::TcpListener;
use tokio::sync::Mutex;

fn sample_scope() -> ArtifactScope {
    ArtifactScope {
        org_id: OrgId::new("org_acme").unwrap(),
        project_id: ProjectId::new("proj_dispatch").unwrap(),
        goal_id: Some(GoalId::new("goal_1").unwrap()),
        ticket_id: Some(TicketId::new("tick_1").unwrap()),
        execution_id: Some(ExecutionId::new("exec_1").unwrap()),
    }
}

fn memory_config() -> ObjectStoreConfig {
    ObjectStoreConfig::from_map(&HashMap::new()).expect("default memory config")
}

#[tokio::test]
async fn memory_backend_round_trip_redaction_retention_and_reference_conversion() {
    let store = ArtifactStore::from_config(&memory_config()).expect("memory store");
    let created_at = DateTime::parse_from_rfc3339("2026-06-15T12:00:00Z")
        .unwrap()
        .with_timezone(&Utc);

    let raw_evidence = json!({
        "summary": "Review approved",
        "auth": "Bearer\tlin_oauth_secretPart1.secretPart2.secretPart3",
        "worker": "dsp_wrk_secretWorkerToken12345",
        "db": "postgres://dispatch:db_secret_pw@127.0.0.1:5432/dispatch"
    })
    .to_string();

    let raw_digest = compute_sha256_digest(raw_evidence.as_bytes());
    let stored_ev = store
        .put_artifact(
            PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::Decisions,
                "decision-plan.json",
                ArtifactPayload::json(raw_evidence),
            )
            .with_artifact_id("art_dec_001")
            .with_created_at(created_at)
            .with_metadata(json!({
                "note": "Authorization: opaque_metadata_secret_99",
                "reviewer": "operator"
            })),
        )
        .await
        .expect("put evidence artifact");

    assert_eq!(
        stored_ev.object_key,
        "artifacts/evidence/org_acme/proj_dispatch/decisions/art_dec_001/decision-plan.json"
    );
    assert_eq!(
        stored_ev.retention_class,
        ArtifactRetentionClass::IndefiniteEvidence
    );
    assert_eq!(stored_ev.expires_at, None);
    assert_ne!(
        stored_ev.sha256, raw_digest,
        "SHA-256 must be computed on post-redaction bytes"
    );
    assert!(stored_ev.redaction_count >= 4);
    assert!(
        stored_ev
            .redacted_categories
            .contains(&RedactionCategory::AuthorizationHeader)
    );
    assert!(
        stored_ev
            .redacted_categories
            .contains(&RedactionCategory::DispatchToken)
    );
    assert!(
        stored_ev
            .redacted_categories
            .contains(&RedactionCategory::UrlUserinfo)
    );

    // Metadata strings must also be redacted before persistence.
    let meta_rendered = stored_ev.metadata.to_string();
    assert!(!meta_rendered.contains("opaque_metadata_secret_99"));
    assert!(meta_rendered.contains(REDACTED_PLACEHOLDER));

    let artifact_ref = stored_ev
        .to_artifact_reference()
        .expect("build ArtifactReference");
    assert_eq!(artifact_ref.id, "art_dec_001");
    assert_eq!(artifact_ref.org_id.as_str(), "org_acme");
    assert_eq!(
        artifact_ref.project_id.as_ref().map(|p| p.as_str()),
        Some("proj_dispatch")
    );
    assert_eq!(artifact_ref.kind, "decisions");
    assert_eq!(artifact_ref.object_key, stored_ev.object_key);
    assert_eq!(artifact_ref.sha256, stored_ev.sha256);
    assert_eq!(artifact_ref.expires_at, None);

    // HEAD / exists / GET with SHA-256 verification.
    assert!(store.exists(&stored_ev.object_key).await.unwrap());
    let head = store
        .head_artifact(&stored_ev.object_key)
        .await
        .unwrap()
        .expect("head metadata");
    assert_eq!(head.size_bytes, stored_ev.size_bytes);

    let downloaded = store
        .get_artifact(&stored_ev.object_key, Some(&stored_ev.sha256))
        .await
        .expect("get with matching sha256");
    assert_eq!(downloaded.sha256, stored_ev.sha256);
    let body = downloaded.as_utf8().unwrap();
    assert!(!body.contains("lin_oauth_secretPart1"));
    assert!(!body.contains("secretPart2"));
    assert!(!body.contains("secretPart3"));
    assert!(!body.contains("dsp_wrk_secretWorkerToken12345"));
    assert!(!body.contains("db_secret_pw"));
    assert!(body.contains(REDACTED_PLACEHOLDER));

    // Wrong expected SHA-256 must fail closed with IntegrityMismatch.
    let wrong_sha = Sha256Digest::parse("0".repeat(64)).unwrap();
    assert!(matches!(
        store
            .get_artifact(&stored_ev.object_key, Some(&wrong_sha))
            .await,
        Err(StorageError::IntegrityMismatch { .. })
    ));

    // Verbose log goes under `<prefix>/logs/...` with `created_at + 90 days` expiration.
    let stored_log = store
        .put_artifact(
            PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::VerboseToolLog,
                "tool-run.log",
                ArtifactPayload::plain_text("line1\nCookie: sid=opaque_cookie_val\n"),
            )
            .with_artifact_id("art_log_001")
            .with_created_at(created_at),
        )
        .await
        .expect("put verbose log");
    assert_eq!(
        stored_log.object_key,
        "artifacts/logs/org_acme/proj_dispatch/verbose_tool_log/art_log_001/tool-run.log"
    );
    assert_eq!(
        stored_log.retention_class,
        ArtifactRetentionClass::VerboseLog
    );
    assert_eq!(
        stored_log.expires_at,
        Some(created_at + TimeDelta::days(90))
    );

    // Delete & verify not found.
    store
        .delete_artifact(&stored_ev.object_key)
        .await
        .expect("delete artifact");
    assert!(!store.exists(&stored_ev.object_key).await.unwrap());
    assert!(matches!(
        store.get_artifact(&stored_ev.object_key, None).await,
        Err(StorageError::NotFound { .. })
    ));
}

#[tokio::test]
async fn local_backend_creates_dir_stores_redacted_bytes_and_cleans_up() {
    let tmp = TempDir::new().expect("tempdir");
    let nested_dir = tmp.path().join("nested").join("artifacts");

    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "local".into());
    env.insert(
        "OBJECT_STORE_LOCAL_DIR".into(),
        nested_dir.to_string_lossy().into_owned(),
    );
    env.insert("OBJECT_STORE_PREFIX".into(), "dispatch-dev/".into());
    env.insert("OBJECT_STORE_LOG_RETENTION_DAYS".into(), "30".into());

    let cfg = ObjectStoreConfig::from_map(&env).expect("valid local config");
    let store = ArtifactStore::from_config(&cfg).expect("init local store");
    assert!(nested_dir.is_dir(), "local_dir should be auto-created");

    let stored = store
        .put_artifact(
            PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::Reviews,
                "review.md",
                ArtifactPayload::markdown(
                    "LGTM! Never leak ghp_localSecretToken987654321 or sk-ant-secretApiKeyValue123456.",
                ),
            )
            .with_artifact_id("art_rev_001"),
        )
        .await
        .expect("put local review artifact");

    assert_eq!(
        stored.object_key,
        "dispatch-dev/evidence/org_acme/proj_dispatch/reviews/art_rev_001/review.md"
    );

    // Inspect raw file on disk to guarantee secrets never touched disk.
    let disk_path = nested_dir.join(&stored.object_key);
    let raw_on_disk = std::fs::read_to_string(&disk_path).expect("read on-disk file");
    assert!(!raw_on_disk.contains("ghp_localSecretToken987654321"));
    assert!(!raw_on_disk.contains("sk-ant-secretApiKeyValue123456"));
    assert!(raw_on_disk.contains(REDACTED_PLACEHOLDER));

    let retrieved = store
        .get_artifact(&stored.object_key, Some(&stored.sha256))
        .await
        .expect("get from local store");
    assert_eq!(retrieved.as_utf8().unwrap(), raw_on_disk);

    store
        .delete_artifact(&stored.object_key)
        .await
        .expect("delete local object");
    assert!(!store.exists(&stored.object_key).await.unwrap());
}

#[derive(Default)]
struct MockS3State {
    objects: HashMap<String, (Bytes, String)>,
    put_requests: Vec<CapturedPut>,
}

struct CapturedPut {
    path: String,
    authorization_header: Option<String>,
    content_type: Option<String>,
    body: Bytes,
}

async fn mock_s3_put(
    State(state): State<Arc<Mutex<MockS3State>>>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
    headers: HeaderMap,
    body: Bytes,
) -> impl IntoResponse {
    let full_key = format!("{bucket}/{key}");
    let etag = format!("\"{}\"", compute_sha256_digest(&body));
    let mut guard = state.lock().await;
    guard.put_requests.push(CapturedPut {
        path: full_key.clone(),
        authorization_header: headers
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string),
        content_type: headers
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .map(str::to_string),
        body: body.clone(),
    });
    guard.objects.insert(full_key, (body, etag.clone()));
    (StatusCode::OK, [(header::ETAG, etag)])
}

async fn mock_s3_get(
    State(state): State<Arc<Mutex<MockS3State>>>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
) -> impl IntoResponse {
    let full_key = format!("{bucket}/{key}");
    let guard = state.lock().await;
    match guard.objects.get(&full_key) {
        Some((bytes, etag)) => (
            StatusCode::OK,
            [
                (header::ETAG, etag.clone()),
                (
                    header::LAST_MODIFIED,
                    "Mon, 15 Jun 2026 12:00:00 GMT".to_string(),
                ),
                (header::CONTENT_LENGTH, bytes.len().to_string()),
            ],
            bytes.clone(),
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn mock_s3_head(
    State(state): State<Arc<Mutex<MockS3State>>>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
) -> impl IntoResponse {
    let full_key = format!("{bucket}/{key}");
    let guard = state.lock().await;
    match guard.objects.get(&full_key) {
        Some((bytes, etag)) => (
            StatusCode::OK,
            [
                (header::ETAG, etag.clone()),
                (
                    header::LAST_MODIFIED,
                    "Mon, 15 Jun 2026 12:00:00 GMT".to_string(),
                ),
                (header::CONTENT_LENGTH, bytes.len().to_string()),
            ],
        )
            .into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn mock_s3_delete(
    State(state): State<Arc<Mutex<MockS3State>>>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
) -> impl IntoResponse {
    let full_key = format!("{bucket}/{key}");
    let mut guard = state.lock().await;
    guard.objects.remove(&full_key);
    StatusCode::NO_CONTENT
}

async fn mock_s3_batch_delete(
    State(state): State<Arc<Mutex<MockS3State>>>,
    AxumPath(bucket): AxumPath<String>,
    Query(query): Query<HashMap<String, String>>,
    body: Bytes,
) -> impl IntoResponse {
    if !query.contains_key("delete") {
        return StatusCode::BAD_REQUEST.into_response();
    }
    let body_str = std::str::from_utf8(&body).unwrap_or("");
    let mut deleted_xml = String::from(
        r#"<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">"#,
    );
    let mut guard = state.lock().await;
    let mut rest = body_str;
    while let Some(start) = rest.find("<Key>") {
        let after_start = &rest[start + 5..];
        let Some(end) = after_start.find("</Key>") else {
            break;
        };
        let key = &after_start[..end];
        guard.objects.remove(&format!("{bucket}/{key}"));
        deleted_xml.push_str("<Deleted><Key>");
        deleted_xml.push_str(key);
        deleted_xml.push_str("</Key></Deleted>");
        rest = &after_start[end + 6..];
    }
    deleted_xml.push_str("</DeleteResult>");
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/xml")],
        deleted_xml,
    )
        .into_response()
}

#[tokio::test]
async fn s3_backend_talks_to_local_mock_server_with_prefix_separation_and_zero_wire_secrets() {
    let mock_state = Arc::new(Mutex::new(MockS3State::default()));
    let app = Router::new()
        .route("/{bucket}", post(mock_s3_batch_delete))
        .route(
            "/{bucket}/{*key}",
            put(mock_s3_put)
                .get(mock_s3_get)
                .head(mock_s3_head)
                .delete(mock_s3_delete),
        )
        .with_state(Arc::clone(&mock_state));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });

    let b2_key_id = "004mockkeyid1234567890abcd";
    let b2_app_key = "K004MockApplicationSecretKey9876543210";

    let mut env = HashMap::new();
    env.insert("OBJECT_STORE_BACKEND".into(), "b2".into());
    env.insert("OBJECT_STORE_ENDPOINT".into(), format!("http://{addr}"));
    env.insert("OBJECT_STORE_REGION".into(), "us-west-004".into());
    env.insert("OBJECT_STORE_BUCKET".into(), "dispatch-b2-test".into());
    env.insert("OBJECT_STORE_PREFIX".into(), "artifacts/".into());
    env.insert("OBJECT_STORE_ACCESS_KEY_ID".into(), b2_key_id.into());
    env.insert("OBJECT_STORE_SECRET_ACCESS_KEY".into(), b2_app_key.into());
    env.insert("OBJECT_STORE_LOG_RETENTION_DAYS".into(), "90".into());

    let cfg = ObjectStoreConfig::from_map(&env).expect("valid loopback s3 config");
    let store = ArtifactStore::from_config(&cfg).expect("build s3 store");

    let ev_secret = "lin_oauth_wire_secret.part2.part3";
    let log_secret = "dsp_sess_wire_session_secret_42";
    let custom_secret = "custom-ephemeral-runtime-secret-xyz";

    let stored_ev = store
        .put_artifact(
            PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::FinalEvidence,
                "final.json",
                ArtifactPayload::json(
                    json!({
                        "auth": format!("Bearer\t{ev_secret}"),
                        "accidental_b2_key": b2_key_id,
                        "accidental_b2_secret": b2_app_key,
                        "custom": custom_secret,
                    })
                    .to_string(),
                ),
            )
            .with_artifact_id("art_s3_ev")
            .with_extra_secrets([custom_secret]),
        )
        .await
        .expect("S3 PUT evidence");

    let stored_log = store
        .put_artifact(
            PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::VerboseToolLog,
                "run.log",
                ArtifactPayload::plain_text(format!(
                    "Cookie: dispatch_session={log_secret}\nurl=https://u:p_secret@example.com/cb?X-Amz-Signature=sigsecret99\n"
                )),
            )
            .with_artifact_id("art_s3_log"),
        )
        .await
        .expect("S3 PUT log");

    // Inspect captured HTTP PUT requests on the mock S3 server.
    {
        let guard = mock_state.lock().await;
        assert_eq!(guard.put_requests.len(), 2);

        let ev_put = &guard.put_requests[0];
        assert_eq!(
            ev_put.path,
            "dispatch-b2-test/artifacts/evidence/org_acme/proj_dispatch/final_evidence/art_s3_ev/final.json"
        );
        assert!(
            ev_put
                .authorization_header
                .as_deref()
                .is_some_and(|h| h.starts_with("AWS4-HMAC-SHA256 ")),
            "expected SigV4 signed request"
        );
        assert_eq!(
            ev_put.content_type.as_deref(),
            Some("application/json; charset=utf-8")
        );

        let log_put = &guard.put_requests[1];
        assert_eq!(
            log_put.path,
            "dispatch-b2-test/artifacts/logs/org_acme/proj_dispatch/verbose_tool_log/art_s3_log/run.log"
        );
        assert_eq!(
            log_put.content_type.as_deref(),
            Some("text/plain; charset=utf-8")
        );

        // Verify ZERO raw secrets were ever sent over the wire in any PUT body.
        for put_req in &guard.put_requests {
            let body_str = std::str::from_utf8(&put_req.body).expect("utf-8 body");
            for forbidden in [
                ev_secret,
                "part2.part3",
                log_secret,
                custom_secret,
                b2_key_id,
                b2_app_key,
                "p_secret",
                "sigsecret99",
            ] {
                assert!(
                    !body_str.contains(forbidden),
                    "wire PUT body leaked `{forbidden}`: {body_str}"
                );
            }
            assert!(body_str.contains(REDACTED_PLACEHOLDER));
        }
    }

    // Round-trip HEAD, GET with SHA-256 verification, and DELETE over HTTP S3.
    assert!(store.exists(&stored_ev.object_key).await.unwrap());
    assert!(store.exists(&stored_log.object_key).await.unwrap());

    let ev_got = store
        .get_artifact(&stored_ev.object_key, Some(&stored_ev.sha256))
        .await
        .expect("S3 GET evidence");
    assert_eq!(ev_got.sha256, stored_ev.sha256);

    let log_got = store
        .get_artifact(&stored_log.object_key, Some(&stored_log.sha256))
        .await
        .expect("S3 GET log");
    assert_eq!(log_got.sha256, stored_log.sha256);

    store
        .delete_artifact(&stored_ev.object_key)
        .await
        .expect("S3 DELETE evidence");
    store
        .delete_artifact(&stored_log.object_key)
        .await
        .expect("S3 DELETE log");

    assert!(!store.exists(&stored_ev.object_key).await.unwrap());
    assert!(!store.exists(&stored_log.object_key).await.unwrap());
    assert!(matches!(
        store.get_artifact(&stored_ev.object_key, None).await,
        Err(StorageError::NotFound { .. })
    ));

    server.abort();
}

#[test]
fn redaction_pipeline_covers_all_secret_formats_edge_cases_and_is_idempotent() {
    let custom_secret = "ultra-custom-secret-token-7788";
    let redactor = Redactor::with_extra_secrets([custom_secret]);

    // Debug output must never leak registered extra secrets.
    let redactor_debug = format!("{redactor:?}");
    assert!(!redactor_debug.contains(custom_secret));

    let pem_rsa = "-----BEGIN RSA PRIVATE KEY-----\nMIIEpAIBAAKCAQEA0Z3VS5JJcds3xfn/ygWyF8PbnGy0AHB7M\nSECONDLINEOFSECRETKEYDATA1234567890==\n-----END RSA PRIVATE KEY-----";
    let pem_truncated = "-----BEGIN OPENSSH PRIVATE KEY-----\nb3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQAAAAAAAAABAAAAMwAAAA==\nAAAAE2VjZHNhLXNoYTItbmlzdHAyNTYAAAAIbmlzdHAyNTY=";

    let input = format!(
        "\
Authorization:\tBearer\ttab_ows_secret_99
Authorization: Bearer lin_oauth_prefixA.suffixB.suffixC
Authorization: Basic dXNlcjpzdXBlcl9zZWNyZXQ=
Authorization: Token opaque_token_scheme_val
Authorization: opaque_no_scheme_token_123
Proxy-Authorization: opaque_proxy_secret
X-Api-Key: x_api_secret_val
Bearer \nBearer eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ1c2VyMTIzIn0.signaturePayload99
Cookie:\tdispatch_session=dsp_sess_cookieSecret1; __Host-oidc_tx=dsp_tx_txSecret2; opaque=opaqueCookie3
Set-Cookie: __Host-dispatch_session=opaqueSetCookieVal; Path=/; HttpOnly; Secure
tokens: dsp_own_ownTok1 dsp_wrk_wrkTok2.sub dsp_fv_fvTok3 dsp_csrf_csrfTok4
linear: lin_api_linearApi1 lin_oauth_linearOauth2.tail
github: ghp_gh1 gho_gh2 ghu_gh3 ghs_gh4 ghr_gh5 github_pat_11ABCDEF_secret
providers: sk-ant-api03-secretAnthropicKey sk-proj-secretOpenAiKey sk-1234567890abcdef123456
cloud: AKIAIOSFODNN7EXAMPLE K004BackblazeAppSecretKey123456789
AWS_SECRET_ACCESS_KEY=aws_secret_val_999
OBJECT_STORE_SECRET_ACCESS_KEY=\"b2_secret_env_888\"
urls: https://user:urlPass123@example.com/repo postgres://dispatch:pgPass456@127.0.0.1:5432/dispatch redis://:redisPw@127.0.0.1:6379
safe_url: https://example.com/@handle/repo
query: https://api.example.com/cb?access_token=qTok1&code=qCode2&client_secret=qSec3&X-Amz-Signature=qSig4&page=2
custom: {custom_secret}
{pem_rsa}
{pem_truncated}
prose: basic auth failed because the token expired for cupbearer note
"
    );

    let first = redactor.redact_str(&input);
    let scrubbed = first.redacted_str().expect("valid utf-8");

    // Result Debug must never leak raw bytes or secrets.
    let res_debug = format!("{first:?}");
    assert!(!res_debug.contains("tab_ows_secret_99"));

    for secret in [
        "tab_ows_secret_99",
        "lin_oauth_prefixA",
        "suffixB",
        "suffixC",
        "dXNlcjpzdXBlcl9zZWNyZXQ=",
        "opaque_token_scheme_val",
        "opaque_no_scheme_token_123",
        "opaque_proxy_secret",
        "x_api_secret_val",
        "eyJhbGciOiJIUzI1NiJ9",
        "signaturePayload99",
        "dsp_sess_cookieSecret1",
        "dsp_tx_txSecret2",
        "opaqueCookie3",
        "opaqueSetCookieVal",
        "dsp_own_ownTok1",
        "dsp_wrk_wrkTok2",
        "dsp_fv_fvTok3",
        "dsp_csrf_csrfTok4",
        "lin_api_linearApi1",
        "lin_oauth_linearOauth2",
        ".tail",
        "ghp_gh1",
        "gho_gh2",
        "ghu_gh3",
        "ghs_gh4",
        "ghr_gh5",
        "github_pat_11ABCDEF_secret",
        "sk-ant-api03-secretAnthropicKey",
        "sk-proj-secretOpenAiKey",
        "sk-1234567890abcdef123456",
        "AKIAIOSFODNN7EXAMPLE",
        "K004BackblazeAppSecretKey123456789",
        "aws_secret_val_999",
        "b2_secret_env_888",
        "urlPass123",
        "pgPass456",
        "redisPw",
        "qTok1",
        "qCode2",
        "qSec3",
        "qSig4",
        custom_secret,
        "MIIEpAIBAAKCAQEA0Z3VS5JJcds3xfn/ygWyF8PbnGy0AHB7M",
        "b3BlbnNzaC1rZXktdjEAAAAABG5vbmUAAAAEbm9uZQAAAAAAAAABAAAAMwAAAA==",
    ] {
        assert!(
            !scrubbed.contains(secret),
            "secret `{secret}` leaked in redacted output:\n{scrubbed}"
        );
    }

    // Safe non-secret text, query params, cookie attributes, and @-path URLs must survive intact.
    assert!(scrubbed.contains("https://example.com/@handle/repo"));
    assert!(scrubbed.contains("&page=2"));
    assert!(scrubbed.contains("Path=/; HttpOnly; Secure"));
    assert!(
        scrubbed.contains("prose: basic auth failed because the token expired for cupbearer note")
    );

    // Verify every expected category was reported.
    for expected_cat in [
        RedactionCategory::ExtraSecret,
        RedactionCategory::AuthorizationHeader,
        RedactionCategory::CookieHeader,
        RedactionCategory::DispatchToken,
        RedactionCategory::LinearToken,
        RedactionCategory::GitHubToken,
        RedactionCategory::ProviderApiKey,
        RedactionCategory::CloudCredential,
        RedactionCategory::Jwt,
        RedactionCategory::PemPrivateKey,
        RedactionCategory::UrlUserinfo,
        RedactionCategory::SensitiveQueryParam,
    ] {
        assert!(
            first.redacted_categories.contains(&expected_cat),
            "missing expected category {expected_cat:?} in {:?}",
            first.redacted_categories
        );
    }

    // Re-redacting already-redacted text must be strictly idempotent with 0 new redactions.
    let second = redactor.redact_str(scrubbed);
    assert_eq!(second.redacted_bytes, first.redacted_bytes);
    assert_eq!(second.redaction_count, 0);
    assert!(second.redacted_categories.is_empty());

    // Multi-line logs serialized inside JSON strings (escaped `\n`, `\t`) must also be scrubbed.
    let json_escaped = json!({
        "stderr": "start\nAuthorization:\tBearer\tjson_tab_secret_1\nAuthorization: opaque_json_auth_2\nCookie: sid=opaque_json_cookie_3\nlin_oauth_jsonTok4.tail\ndsp_wrk_jsonTok5\nend"
    })
    .to_string();
    let json_scrubbed_res = redactor.redact_str(&json_escaped);
    let json_scrubbed = json_scrubbed_res.redacted_str().unwrap();
    for secret in [
        "json_tab_secret_1",
        "opaque_json_auth_2",
        "opaque_json_cookie_3",
        "lin_oauth_jsonTok4",
        ".tail",
        "dsp_wrk_jsonTok5",
    ] {
        assert!(
            !json_scrubbed.contains(secret),
            "JSON-escaped log leaked `{secret}`: {json_scrubbed}"
        );
    }
    assert!(json_scrubbed.contains("start"));
    assert!(json_scrubbed.contains("end"));
}

#[tokio::test]
async fn rejects_uninspectable_binary_smuggling_size_bounds_and_path_traversal() {
    let store = ArtifactStore::from_config_with_options(
        &memory_config(),
        ArtifactStoreOptions {
            max_artifact_bytes: 256,
            max_binary_artifact_bytes: 128,
            extra_secrets: Vec::new(),
        },
    )
    .expect("store with strict bounds");

    // 1. Non-UTF-8 bytes cannot be uploaded via Text payload.
    let invalid_utf8 = vec![0xff, 0xfe, 0x00, b'B', b'e', b'a', b'r', b'e', b'r'];
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::VerboseToolLog,
                "bad.log",
                ArtifactPayload::text_bytes(invalid_utf8, "text/plain"),
            ))
            .await,
        Err(StorageError::Redaction(RedactionError::InvalidUtf8))
    ));

    // 2. Raw text/secrets smuggled as Binary `image/png` fails magic-byte check.
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::FinalEvidence,
                "fake.png",
                ArtifactPayload::binary(
                    b"Authorization: Bearer sneaky_secret".to_vec(),
                    "image/png"
                ),
            ))
            .await,
        Err(StorageError::BinarySignatureMismatch { .. })
    ));

    // 3. Disallowed binary content types (e.g. `application/octet-stream`, `image/svg+xml`) fail closed.
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::FinalEvidence,
                "raw.bin",
                ArtifactPayload::binary(vec![1, 2, 3, 4], "application/octet-stream"),
            ))
            .await,
        Err(StorageError::UnsupportedContentType { .. })
    ));
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::FinalEvidence,
                "diagram.svg",
                ArtifactPayload::binary(b"<svg>Bearer secret</svg>".to_vec(), "image/svg+xml"),
            ))
            .await,
        Err(StorageError::UnsupportedContentType { .. })
    ));

    // 4. Binary payloads are disallowed for verbose logs even with valid PNG magic header.
    let valid_png = b"\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR".to_vec();
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::VerboseToolLog,
                "shot.png",
                ArtifactPayload::binary(valid_png.clone(), "image/png"),
            ))
            .await,
        Err(StorageError::BinaryNotAllowedForLogs)
    ));

    // 5. Valid PNG evidence succeeds and round-trips cleanly.
    let stored_png = store
        .put_artifact(PutArtifactRequest::new(
            sample_scope(),
            ArtifactKind::FinalEvidence,
            "shot.png",
            ArtifactPayload::binary(valid_png.clone(), "image/png"),
        ))
        .await
        .expect("valid png evidence");
    let got_png = store
        .get_artifact(&stored_png.object_key, Some(&stored_png.sha256))
        .await
        .expect("get png");
    assert_eq!(got_png.bytes.as_ref(), valid_png.as_slice());

    // 6. Size ceilings enforced for both text and binary payloads.
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::VerboseToolLog,
                "big.log",
                ArtifactPayload::plain_text("a".repeat(257)),
            ))
            .await,
        Err(StorageError::PayloadTooLarge { .. })
    ));
    let mut oversized_png = valid_png;
    oversized_png.resize(129, 0);
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::FinalEvidence,
                "big.png",
                ArtifactPayload::binary(oversized_png, "image/png"),
            ))
            .await,
        Err(StorageError::PayloadTooLarge { .. })
    ));

    // 7. Path traversal, `#` staging-reserved names, and prefix escapes are rejected.
    for bad_file in [
        "../escape.txt",
        "sub/file.txt",
        ".hidden",
        "file#123",
        "a\\b",
    ] {
        assert!(
            matches!(
                store
                    .put_artifact(PutArtifactRequest::new(
                        sample_scope(),
                        ArtifactKind::Decisions,
                        bad_file,
                        ArtifactPayload::plain_text("ok"),
                    ))
                    .await,
                Err(StorageError::InvalidObjectKey(_))
            ),
            "expected InvalidObjectKey for file_name `{bad_file}`"
        );
    }

    for bad_key in [
        "../artifacts/evidence/org/proj/decisions/id/f.txt",
        "/artifacts/evidence/org/proj/decisions/id/f.txt",
        "other/evidence/org/proj/decisions/id/f.txt",
        "artifacts/other/org/proj/decisions/id/f.txt",
        "artifacts/evidence/org/../proj/decisions/id/f.txt",
        "artifacts/evidence/org\\proj/decisions/id/f.txt",
        "artifacts/evidence/org/proj/decisions/id/f.txt\n",
    ] {
        assert!(matches!(
            store.get_artifact(bad_key, None).await,
            Err(StorageError::InvalidObjectKey(_))
        ));
        assert!(matches!(
            store.head_artifact(bad_key).await,
            Err(StorageError::InvalidObjectKey(_))
        ));
        assert!(matches!(
            store.delete_artifact(bad_key).await,
            Err(StorageError::InvalidObjectKey(_))
        ));
    }

    // 8. Scope hierarchy violations rejected before upload.
    let bad_scope = ArtifactScope {
        org_id: OrgId::new("org_acme").unwrap(),
        project_id: ProjectId::new("proj_dispatch").unwrap(),
        goal_id: None,
        ticket_id: Some(TicketId::new("tick_orphan").unwrap()),
        execution_id: None,
    };
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                bad_scope,
                ArtifactKind::Decisions,
                "d.json",
                ArtifactPayload::json("{}"),
            ))
            .await,
        Err(StorageError::InvalidScope(_))
    ));
}

#[test]
fn object_store_config_validation_fails_closed_on_all_invalid_inputs() {
    // 1. Zero log retention days rejected.
    let mut zero_days = HashMap::new();
    zero_days.insert("OBJECT_STORE_LOG_RETENTION_DAYS".into(), "0".into());
    assert!(matches!(
        ObjectStoreConfig::from_map(&zero_days),
        Err(ConfigError::InvalidValue {
            key: "OBJECT_STORE_LOG_RETENTION_DAYS",
            ..
        })
    ));

    // 2. Non-loopback plaintext HTTP endpoint rejected.
    let mut bad_http = HashMap::new();
    bad_http.insert("OBJECT_STORE_BACKEND".into(), "s3".into());
    bad_http.insert(
        "OBJECT_STORE_ENDPOINT".into(),
        "http://s3.us-west-004.backblazeb2.com".into(),
    );
    bad_http.insert("OBJECT_STORE_REGION".into(), "us-west-004".into());
    bad_http.insert("OBJECT_STORE_BUCKET".into(), "dispatch-bucket".into());
    bad_http.insert("OBJECT_STORE_ACCESS_KEY_ID".into(), "key-id".into());
    bad_http.insert("OBJECT_STORE_SECRET_ACCESS_KEY".into(), "app-key".into());
    assert!(matches!(
        ObjectStoreConfig::from_map(&bad_http),
        Err(ConfigError::InvalidValue {
            key: "OBJECT_STORE_ENDPOINT",
            ..
        })
    ));

    // 3. Missing required B2/S3 fields fail closed.
    let mut full_b2 = bad_http;
    full_b2.insert(
        "OBJECT_STORE_ENDPOINT".into(),
        "https://s3.us-west-004.backblazeb2.com".into(),
    );
    assert!(ObjectStoreConfig::from_map(&full_b2).is_ok());

    for required in [
        "OBJECT_STORE_ENDPOINT",
        "OBJECT_STORE_REGION",
        "OBJECT_STORE_BUCKET",
        "OBJECT_STORE_ACCESS_KEY_ID",
        "OBJECT_STORE_SECRET_ACCESS_KEY",
    ] {
        let mut missing = full_b2.clone();
        missing.remove(required);
        assert!(matches!(
            ObjectStoreConfig::from_map(&missing),
            Err(ConfigError::InvalidValue { key, .. }) if key == required
        ));
    }

    // 4. Traversal / leading slash / backslash / control-char prefixes rejected.
    for bad_prefix in ["../outside", "/leading", "a/../b", "a\\b", "a\nb", "a\0b"] {
        let mut env = HashMap::new();
        env.insert("OBJECT_STORE_PREFIX".into(), bad_prefix.into());
        assert!(matches!(
            ObjectStoreConfig::from_map(&env),
            Err(ConfigError::InvalidValue {
                key: "OBJECT_STORE_PREFIX",
                ..
            })
        ));
    }

    // 5. Mutating a previously valid struct cannot bypass `ArtifactStore::from_config`.
    let mut mutated = ObjectStoreConfig::from_map(&full_b2).unwrap();
    mutated.endpoint = Some("http://s3.us-west-004.backblazeb2.com".to_string());
    assert!(matches!(
        ArtifactStore::from_config(&mutated),
        Err(StorageError::InvalidConfig(_))
    ));
}
