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
    ConfigError, ExecutionId, ObjectStoreBackend, ObjectStoreConfig, OrgId, ProductId, ProjectId,
    Sha256Digest, TicketId,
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
        product_id: ProductId::new("prod_dispatch").unwrap(),
        project_id: Some(ProjectId::new("project_1").unwrap()),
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
        "artifacts/evidence/org_acme/prod_dispatch/decisions/art_dec_001/decision-plan.json"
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
        artifact_ref.product_id.as_ref().map(|p| p.as_str()),
        Some("prod_dispatch")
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
        "artifacts/logs/org_acme/prod_dispatch/verbose_tool_log/art_log_001/tool-run.log"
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
        "dispatch-dev/evidence/org_acme/prod_dispatch/reviews/art_rev_001/review.md"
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
            "dispatch-b2-test/artifacts/evidence/org_acme/prod_dispatch/final_evidence/art_s3_ev/final.json"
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
            "dispatch-b2-test/artifacts/logs/org_acme/prod_dispatch/verbose_tool_log/art_s3_log/run.log"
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

fn crc32_ieee(data: &[u8]) -> u32 {
    let mut crc = 0xFFFF_FFFFu32;
    for &byte in data {
        crc ^= u32::from(byte);
        for _ in 0..8 {
            let mask = (crc & 1).wrapping_neg();
            crc = (crc >> 1) ^ (0xEDB8_8320 & mask);
        }
    }
    !crc
}

fn png_chunk(chunk_type: &[u8; 4], data: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(12 + data.len());
    out.extend_from_slice(&(data.len() as u32).to_be_bytes());
    out.extend_from_slice(chunk_type);
    out.extend_from_slice(data);
    let crc = crc32_ieee(&out[4..]);
    out.extend_from_slice(&crc.to_be_bytes());
    out
}

fn minimal_valid_image(format: image::ImageFormat) -> Vec<u8> {
    let mut out = Vec::new();
    let mut cursor = std::io::Cursor::new(&mut out);
    match format {
        image::ImageFormat::Jpeg => {
            let img = image::RgbImage::from_pixel(1, 1, image::Rgb([200, 100, 50]));
            img.write_to(&mut cursor, format).expect("encode jpeg");
        }
        _ => {
            let img = image::RgbaImage::from_pixel(1, 1, image::Rgba([200, 100, 50, 255]));
            img.write_to(&mut cursor, format).expect("encode image");
        }
    }
    out
}

fn minimal_valid_png() -> Vec<u8> {
    minimal_valid_image(image::ImageFormat::Png)
}

fn minimal_valid_jpeg() -> Vec<u8> {
    minimal_valid_image(image::ImageFormat::Jpeg)
}

fn minimal_valid_gif() -> Vec<u8> {
    minimal_valid_image(image::ImageFormat::Gif)
}

fn minimal_valid_webp() -> Vec<u8> {
    minimal_valid_image(image::ImageFormat::WebP)
}

#[tokio::test]
async fn rejects_uninspectable_binary_smuggling_size_bounds_and_path_traversal() {
    let store = ArtifactStore::from_config_with_options(
        &memory_config(),
        ArtifactStoreOptions {
            max_artifact_bytes: 2048,
            max_binary_artifact_bytes: 1024,
            ..ArtifactStoreOptions::default()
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

    // 2. Raw text/secrets smuggled as Binary `image/png` (both without and WITH PNG magic prefix!)
    //    must fail structural validation.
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

    let mut magic_smuggle = b"\x89PNG\r\n\x1a\n".to_vec();
    magic_smuggle.extend_from_slice(b"Authorization: Bearer smuggled_after_png_magic");
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::FinalEvidence,
                "smuggle.png",
                ArtifactPayload::binary(magic_smuggle, "image/png"),
            ))
            .await,
        Err(StorageError::BinarySignatureMismatch { .. })
    ));

    // PNG carrying a `tEXt` metadata chunk with credentials must be rejected.
    let mut png_with_text = b"\x89PNG\r\n\x1a\n".to_vec();
    png_with_text.extend_from_slice(&png_chunk(
        b"IHDR",
        &[0, 0, 0, 1, 0, 0, 0, 1, 8, 2, 0, 0, 0],
    ));
    png_with_text.extend_from_slice(&png_chunk(b"tEXt", b"Comment\0Bearer secret_in_text_chunk"));
    png_with_text.extend_from_slice(&png_chunk(
        b"IDAT",
        &[0x78, 0x9c, 0x63, 0x60, 0x00, 0x00, 0x00, 0x05, 0x00, 0x01],
    ));
    png_with_text.extend_from_slice(&png_chunk(b"IEND", &[]));
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::FinalEvidence,
                "meta.png",
                ArtifactPayload::binary(png_with_text, "image/png"),
            ))
            .await,
        Err(StorageError::BinarySignatureMismatch { .. })
    ));

    // PNG with trailing bytes after IEND must be rejected.
    let mut png_with_trailing = minimal_valid_png();
    png_with_trailing.extend_from_slice(b"trailing_secret_payload");
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::FinalEvidence,
                "trailing.png",
                ArtifactPayload::binary(png_with_trailing, "image/png"),
            ))
            .await,
        Err(StorageError::BinarySignatureMismatch { .. })
    ));

    // JPEG carrying a COM comment segment must be rejected.
    let mut jpeg_with_com = vec![0xFF, 0xD8, 0xFF, 0xFE, 0x00, 0x08];
    jpeg_with_com.extend_from_slice(b"secret");
    jpeg_with_com.extend_from_slice(&minimal_valid_jpeg()[2..]);
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::FinalEvidence,
                "comment.jpg",
                ArtifactPayload::binary(jpeg_with_com, "image/jpeg"),
            ))
            .await,
        Err(StorageError::BinarySignatureMismatch { .. })
    ));

    // GIF carrying a Comment Extension (0x21 0xFE) must be rejected.
    let mut gif_with_comment = b"GIF89a".to_vec();
    gif_with_comment.extend_from_slice(&[1, 0, 1, 0, 0, 0, 0]);
    gif_with_comment.extend_from_slice(&[0x21, 0xFE, 0x06]);
    gif_with_comment.extend_from_slice(b"secret");
    gif_with_comment.push(0x00);
    gif_with_comment.extend_from_slice(&minimal_valid_gif()[13..]);
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::FinalEvidence,
                "comment.gif",
                ArtifactPayload::binary(gif_with_comment, "image/gif"),
            ))
            .await,
        Err(StorageError::BinarySignatureMismatch { .. })
    ));

    // WebP carrying an EXIF metadata chunk must be rejected.
    let mut webp_with_exif = b"RIFF".to_vec();
    let total = 4u32 + (8 + 4) + (8 + 6);
    webp_with_exif.extend_from_slice(&total.to_le_bytes());
    webp_with_exif.extend_from_slice(b"WEBP");
    webp_with_exif.extend_from_slice(b"VP8L");
    webp_with_exif.extend_from_slice(&4u32.to_le_bytes());
    webp_with_exif.extend_from_slice(&[0x2F, 0x00, 0x00, 0x00]);
    webp_with_exif.extend_from_slice(b"EXIF");
    webp_with_exif.extend_from_slice(&6u32.to_le_bytes());
    webp_with_exif.extend_from_slice(b"secret");
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::FinalEvidence,
                "exif.webp",
                ArtifactPayload::binary(webp_with_exif, "image/webp"),
            ))
            .await,
        Err(StorageError::BinarySignatureMismatch { .. })
    ));

    // Plaintext smuggled inside PNG IDAT, oversized sRGB, JPEG SOS, GIF sub-blocks, WebP VP8L,
    // and WebP ANMF nested EXIF sub-chunk must ALL fail decode/validation!
    let mut png_idat_smuggle = b"\x89PNG\r\n\x1a\n".to_vec();
    png_idat_smuggle.extend_from_slice(&png_chunk(
        b"IHDR",
        &[0, 0, 0, 1, 0, 0, 0, 1, 8, 2, 0, 0, 0],
    ));
    png_idat_smuggle.extend_from_slice(&png_chunk(
        b"IDAT",
        b"Authorization: Bearer smuggled_in_idat",
    ));
    png_idat_smuggle.extend_from_slice(&png_chunk(b"IEND", &[]));
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::FinalEvidence,
                "idat-smuggle.png",
                ArtifactPayload::binary(png_idat_smuggle, "image/png"),
            ))
            .await,
        Err(StorageError::BinarySignatureMismatch { .. })
    ));

    let mut png_oversized_srgb = b"\x89PNG\r\n\x1a\n".to_vec();
    png_oversized_srgb.extend_from_slice(&png_chunk(
        b"IHDR",
        &[0, 0, 0, 1, 0, 0, 0, 1, 8, 2, 0, 0, 0],
    ));
    png_oversized_srgb.extend_from_slice(&png_chunk(b"sRGB", b"Bearer oversized_srgb_chunk"));
    png_oversized_srgb.extend_from_slice(&png_chunk(
        b"IDAT",
        &[0x78, 0x9c, 0x63, 0x60, 0x00, 0x00, 0x00, 0x05, 0x00, 0x01],
    ));
    png_oversized_srgb.extend_from_slice(&png_chunk(b"IEND", &[]));
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::FinalEvidence,
                "srgb-smuggle.png",
                ArtifactPayload::binary(png_oversized_srgb, "image/png"),
            ))
            .await,
        Err(StorageError::BinarySignatureMismatch { .. })
    ));

    let mut jpeg_sos_smuggle = vec![0xFF, 0xD8];
    jpeg_sos_smuggle.extend_from_slice(&[
        0xFF, 0xC0, 0x00, 0x0B, 0x08, 0x00, 0x01, 0x00, 0x01, 0x01, 0x01, 0x11, 0x00,
    ]);
    jpeg_sos_smuggle
        .extend_from_slice(&[0xFF, 0xDA, 0x00, 0x08, 0x01, 0x01, 0x00, 0x00, 0x3F, 0x00]);
    jpeg_sos_smuggle.extend_from_slice(b"Authorization: Bearer smuggled_in_jpeg_sos");
    jpeg_sos_smuggle.extend_from_slice(&[0xFF, 0xD9]);
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::FinalEvidence,
                "sos-smuggle.jpg",
                ArtifactPayload::binary(jpeg_sos_smuggle, "image/jpeg"),
            ))
            .await,
        Err(StorageError::BinarySignatureMismatch { .. })
    ));

    let mut gif_subblock_smuggle = b"GIF89a".to_vec();
    gif_subblock_smuggle.extend_from_slice(&[1, 0, 1, 0, 0, 0, 0]);
    gif_subblock_smuggle.extend_from_slice(&[0x2C, 0, 0, 0, 0, 1, 0, 1, 0, 0]);
    gif_subblock_smuggle.push(0x02);
    let gif_secret = b"Authorization: Bearer gif_secret";
    gif_subblock_smuggle.push(gif_secret.len() as u8);
    gif_subblock_smuggle.extend_from_slice(gif_secret);
    gif_subblock_smuggle.extend_from_slice(&[0x00, 0x3B]);
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::FinalEvidence,
                "lzw-smuggle.gif",
                ArtifactPayload::binary(gif_subblock_smuggle, "image/gif"),
            ))
            .await,
        Err(StorageError::BinarySignatureMismatch { .. })
    ));

    let webp_secret = b"Authorization: Bearer webp_vp8l_smuggle";
    let pad = webp_secret.len() & 1;
    let mut webp_vp8l_smuggle = b"RIFF".to_vec();
    let riff_len = (4 + 8 + webp_secret.len() + pad) as u32;
    webp_vp8l_smuggle.extend_from_slice(&riff_len.to_le_bytes());
    webp_vp8l_smuggle.extend_from_slice(b"WEBP");
    webp_vp8l_smuggle.extend_from_slice(b"VP8L");
    webp_vp8l_smuggle.extend_from_slice(&(webp_secret.len() as u32).to_le_bytes());
    webp_vp8l_smuggle.extend_from_slice(webp_secret);
    if pad == 1 {
        webp_vp8l_smuggle.push(0);
    }
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::FinalEvidence,
                "vp8l-smuggle.webp",
                ArtifactPayload::binary(webp_vp8l_smuggle, "image/webp"),
            ))
            .await,
        Err(StorageError::BinarySignatureMismatch { .. })
    ));

    // WebP ANMF carrying a nested EXIF sub-chunk must be rejected.
    let mut webp_anmf_exif = b"RIFF".to_vec();
    let anmf_payload_len = 16u32 + (8 + 6);
    let anmf_riff_len = 4u32 + (8 + anmf_payload_len);
    webp_anmf_exif.extend_from_slice(&anmf_riff_len.to_le_bytes());
    webp_anmf_exif.extend_from_slice(b"WEBP");
    webp_anmf_exif.extend_from_slice(b"ANMF");
    webp_anmf_exif.extend_from_slice(&anmf_payload_len.to_le_bytes());
    webp_anmf_exif.extend_from_slice(&[0u8; 16]);
    webp_anmf_exif.extend_from_slice(b"EXIF");
    webp_anmf_exif.extend_from_slice(&6u32.to_le_bytes());
    webp_anmf_exif.extend_from_slice(b"secret");
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::FinalEvidence,
                "anmf-exif.webp",
                ArtifactPayload::binary(webp_anmf_exif, "image/webp"),
            ))
            .await,
        Err(StorageError::BinarySignatureMismatch { .. })
    ));

    // Multi-frame GIF (two 0x2C descriptors) and animated WebP (ANIM/ANMF) must be rejected.
    let mut multiframe_gif = minimal_valid_gif();
    // Insert a second 0x2C descriptor right before the 0x3B trailer.
    let trailer = multiframe_gif.pop().unwrap();
    let frame_copy = multiframe_gif[13..].to_vec();
    multiframe_gif.extend_from_slice(&frame_copy);
    multiframe_gif.push(trailer);
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::FinalEvidence,
                "anim.gif",
                ArtifactPayload::binary(multiframe_gif, "image/gif"),
            ))
            .await,
        Err(StorageError::BinarySignatureMismatch { .. })
    ));

    // Huge 8192x8000 Luma8 PNG header (>64 MiB when expanded to RGBA8) must fail pre-decode dimension check.
    let mut bomb_png = b"\x89PNG\r\n\x1a\n".to_vec();
    let mut bomb_ihdr = [0u8; 13];
    bomb_ihdr[0..4].copy_from_slice(&8192u32.to_be_bytes());
    bomb_ihdr[4..8].copy_from_slice(&8000u32.to_be_bytes());
    bomb_ihdr[8] = 8; // bit depth
    bomb_ihdr[9] = 0; // Luma8
    bomb_png.extend_from_slice(&png_chunk(b"IHDR", &bomb_ihdr));
    bomb_png.extend_from_slice(&png_chunk(
        b"IDAT",
        &[0x78, 0x9c, 0x63, 0x60, 0x00, 0x00, 0x00, 0x05, 0x00, 0x01],
    ));
    bomb_png.extend_from_slice(&png_chunk(b"IEND", &[]));
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::FinalEvidence,
                "bomb.png",
                ArtifactPayload::binary(bomb_png, "image/png"),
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

    // 4. Binary payloads are disallowed for verbose logs even with a valid PNG image.
    let valid_png = minimal_valid_png();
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

    // 5. Valid metadata-free PNG, JPEG, GIF, and WebP evidence all succeed, re-encode cleanly,
    //    and decode back to valid 1x1 images with verified SHA-256 integrity.
    for (file, media_type, format, bytes) in [
        (
            "shot.png",
            "image/png",
            image::ImageFormat::Png,
            valid_png.clone(),
        ),
        (
            "shot.jpg",
            "image/jpeg",
            image::ImageFormat::Jpeg,
            minimal_valid_jpeg(),
        ),
        (
            "shot.gif",
            "image/gif",
            image::ImageFormat::Gif,
            minimal_valid_gif(),
        ),
        (
            "shot.webp",
            "image/webp",
            image::ImageFormat::WebP,
            minimal_valid_webp(),
        ),
    ] {
        let stored_img = store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::FinalEvidence,
                file,
                ArtifactPayload::binary(bytes, media_type),
            ))
            .await
            .unwrap_or_else(|e| panic!("valid {media_type} failed: {e}"));
        let got_img = store
            .get_artifact(&stored_img.object_key, Some(&stored_img.sha256))
            .await
            .expect("get image");
        let decoded = image::ImageReader::with_format(std::io::Cursor::new(&got_img.bytes), format)
            .decode()
            .unwrap_or_else(|e| panic!("re-encoded {media_type} failed decode: {e}"));
        assert_eq!((decoded.width(), decoded.height()), (1, 1));
    }

    // 6. Size ceilings enforced for both text and binary payloads.
    assert!(matches!(
        store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::VerboseToolLog,
                "big.log",
                ArtifactPayload::plain_text("a".repeat(2049)),
            ))
            .await,
        Err(StorageError::PayloadTooLarge { .. })
    ));
    let mut oversized_png = valid_png;
    oversized_png.resize(1025, 0);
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
        product_id: ProductId::new("prod_dispatch").unwrap(),
        project_id: None,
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

#[tokio::test]
async fn redaction_handles_structured_json_metadata_quoted_cookies_digest_boundaries_and_escaped_json()
 {
    let redactor = Redactor::new();

    // 1. Structured JSON metadata preserves field-name context and stays idempotent.
    let raw_meta = json!({
        "Authorization": "opaque_header_secret",
        "Proxy-Authorization": "Bearer bearer_in_meta_secret",
        "X-Api-Key": "x_api_meta_secret",
        "Cookie": "theme=\"dark\"; dispatch_session=\"quoted_meta_cookie\"; sid=plain_meta_cookie",
        "Set-Cookie": "sid=\"set_cookie_meta_secret\"; Path=/; HttpOnly",
        "client_secret": "oauth_client_meta_secret",
        "aws_secret_access_key": "aws_meta_secret_key",
        "oidc_client_secret": "oidc_meta_secret",
        "headers": {
            "authorization": ["opaque_arr_secret_1", "Basic dXNlcjpwYXNz"]
        },
        "safe_label": "review-round-2"
    });
    let (redacted_meta, count1, cats1) = redactor.redact_json_value(&raw_meta);
    let rendered_meta = redacted_meta.to_string();
    assert!(
        count1 >= 10,
        "expected >=10 metadata redactions, got {count1}"
    );
    assert!(cats1.contains(&RedactionCategory::AuthorizationHeader));
    assert!(cats1.contains(&RedactionCategory::CookieHeader));
    assert!(cats1.contains(&RedactionCategory::CloudCredential));
    for forbidden in [
        "opaque_header_secret",
        "bearer_in_meta_secret",
        "x_api_meta_secret",
        "quoted_meta_cookie",
        "plain_meta_cookie",
        "set_cookie_meta_secret",
        "oauth_client_meta_secret",
        "aws_meta_secret_key",
        "oidc_meta_secret",
        "opaque_arr_secret_1",
        "dXNlcjpwYXNz",
    ] {
        assert!(
            !rendered_meta.contains(forbidden),
            "structured metadata leaked `{forbidden}`: {rendered_meta}"
        );
    }
    assert_eq!(redacted_meta["Authorization"], "[REDACTED]");
    assert_eq!(redacted_meta["Proxy-Authorization"], "Bearer [REDACTED]");
    assert_eq!(redacted_meta["safe_label"], "review-round-2");
    assert!(
        redacted_meta["Set-Cookie"]
            .as_str()
            .unwrap()
            .contains("Path=/; HttpOnly")
    );
    // Idempotency on structured JSON.
    let (redacted_meta_2, count2, cats2) = redactor.redact_json_value(&redacted_meta);
    assert_eq!(redacted_meta_2, redacted_meta);
    assert_eq!(count2, 0);
    assert!(cats2.is_empty());

    // End-to-end through `ArtifactStore::put_artifact` metadata persistence.
    let store = ArtifactStore::from_config(&memory_config()).unwrap();
    let stored = store
        .put_artifact(
            PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::Decisions,
                "meta-check.json",
                ArtifactPayload::json("{}"),
            )
            .with_metadata(raw_meta),
        )
        .await
        .unwrap();
    let stored_meta_str = stored.metadata.to_string();
    assert!(!stored_meta_str.contains("opaque_header_secret"));
    assert!(!stored_meta_str.contains("oauth_client_meta_secret"));

    // 2. RFC 6265 §4.1.1 quoted cookies (single, Set-Cookie, multi-cookie, single-quoted wrapper).
    let cookie_input = "\
Cookie: dispatch_session=\"opaque_quoted_cookie_1\"
Set-Cookie: sid=\"opaque_set_cookie_2\"; HttpOnly; Secure
Cookie: theme=\"dark\"; dispatch_session=opaque_after_quoted_3
'cookie': 'sid=\"opaque_nested_quoted_4\"'
";
    let cookie_res = redactor.redact_str(cookie_input);
    let cookie_out = cookie_res.redacted_str().unwrap();
    for secret in [
        "opaque_quoted_cookie_1",
        "opaque_set_cookie_2",
        "opaque_after_quoted_3",
        "opaque_nested_quoted_4",
    ] {
        assert!(
            !cookie_out.contains(secret),
            "cookie leaked `{secret}`:\n{cookie_out}"
        );
    }
    assert!(cookie_out.contains("; HttpOnly; Secure"));
    assert_eq!(redactor.redact_str(cookie_out).redaction_count, 0);

    // 3. Unquoted `Authorization: Digest` and JSON-embedded `AWS4-HMAC-SHA256` with `\n`.
    let digest_line = "Authorization: Digest username=\"Mufasa\", realm=\"test\", nonce=\"dcd98b71\", response=\"6629fae49393a05397450978507c4ef1\"\nNext: visible_line";
    let digest_out = redactor.redact_str(digest_line);
    let digest_str = digest_out.redacted_str().unwrap();
    for secret in ["Mufasa", "dcd98b71", "6629fae49393a05397450978507c4ef1"] {
        assert!(
            !digest_str.contains(secret),
            "Digest leaked `{secret}`: {digest_str}"
        );
    }
    assert!(digest_str.contains("Next: visible_line"));

    let aws4_json = json!({
        "log": "Authorization: AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20260615/us-east-1/s3/aws4_request, Signature=deadbeef1234\nNextLine=still_visible"
    })
    .to_string();
    let aws4_out = redactor.redact_str(&aws4_json);
    let aws4_str = aws4_out.redacted_str().unwrap();
    assert!(!aws4_str.contains("deadbeef1234"));
    assert!(!aws4_str.contains("AKIAIOSFODNN7EXAMPLE"));
    assert!(aws4_str.contains("NextLine=still_visible"));

    // 4. Trailing non-word characters on Google API key, B2 app key, Slack token, and JWT.
    let trailing_non_word = format!(
        "google=AIza{} b2=K004abcdefghijklmnopqrst== jwt=eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ1c2VyIn0.sig_abc- slack=xoxb-1234567890- end",
        "A".repeat(34) + "-"
    );
    let boundary_res = redactor.redact_str(&trailing_non_word);
    let boundary_str = boundary_res.redacted_str().unwrap();
    assert!(!boundary_str.contains("AIza"));
    assert!(!boundary_str.contains("K004"));
    assert!(!boundary_str.contains("=="));
    assert!(!boundary_str.contains("sig_abc-"));
    assert!(!boundary_str.contains("xoxb-1234567890-"));
    assert!(boundary_str.contains("end"));

    // 5. JSON-embedded `\n` env vars, underscore-prefixed env vars (`OIDC_CLIENT_SECRET=`),
    //    and escaped quotes `\"` in single- and double-encoded JSON.
    let env_json = json!({
        "stderr": "start\nAWS_SECRET_ACCESS_KEY=aws_after_nl_1\nOBJECT_STORE_SECRET_ACCESS_KEY=b2_after_nl_2\nOIDC_CLIENT_SECRET=oidc_secret_3\nLINEAR_OAUTH_CLIENT_SECRET=lin_client_sec_4\nend"
    })
    .to_string();
    let env_out = redactor.redact_str(&env_json);
    let env_str = env_out.redacted_str().unwrap();
    for secret in [
        "aws_after_nl_1",
        "b2_after_nl_2",
        "oidc_secret_3",
        "lin_client_sec_4",
    ] {
        assert!(
            !env_str.contains(secret),
            "env var leaked `{secret}`: {env_str}"
        );
    }
    assert!(env_str.contains("end"));

    let single_escaped = r#"{"client_secret": "part1\"part2", "ok": true}"#;
    let single_out = redactor.redact_str(single_escaped);
    let single_str = single_out.redacted_str().unwrap();
    assert!(!single_str.contains("part1"));
    assert!(!single_str.contains("part2"));
    let parsed_single: serde_json::Value =
        serde_json::from_str(single_str).expect("redacted JSON must remain valid JSON");
    assert_eq!(parsed_single["client_secret"], "[REDACTED]");
    assert_eq!(parsed_single["ok"], true);

    let double_encoded = json!({
        "stdout": r#"{"Authorization":"opaque_double_1","X-Api-Key":"key_double_2","Cookie":"sid=cookie_double_3","client_secret":"partA\"partB"}"#
    })
    .to_string();
    let double_out = redactor.redact_str(&double_encoded);
    let double_str = double_out.redacted_str().unwrap();
    for secret in [
        "opaque_double_1",
        "key_double_2",
        "cookie_double_3",
        "partA",
        "partB",
    ] {
        assert!(
            !double_str.contains(secret),
            "double-encoded JSON leaked `{secret}`: {double_str}"
        );
    }
    let parsed_double: serde_json::Value =
        serde_json::from_str(double_str).expect("outer double-encoded JSON must remain valid JSON");
    assert!(
        parsed_double["stdout"]
            .as_str()
            .unwrap()
            .contains("[REDACTED]")
    );

    // 6. Double-encoded JSON values containing AND ending with escaped backslashes (`\\`),
    //    plus double-encoded RFC 6265 quoted cookies.
    let double_backslash = json!({
        "stdout": r#"{"client_secret":"pass\\word","api_key":"my_bs_val\\","Authorization":"auth\\tail","X-Api-Key":"key\\end","Cookie":"sid=\"quoted_double_cookie\"; theme=dark","Set-Cookie":"sess=\"set_double_cookie\"; HttpOnly"}"#
    })
    .to_string();
    let dbl_bs_res = redactor.redact_str(&double_backslash);
    let dbl_bs_str = dbl_bs_res.redacted_str().unwrap();
    for secret in [
        "pass",
        "word",
        "my_bs_val",
        "auth",
        "tail",
        "key\\end",
        "quoted_double_cookie",
        "set_double_cookie",
        "dark",
    ] {
        assert!(
            !dbl_bs_str.contains(secret),
            "double-encoded backslash/cookie leaked `{secret}`: {dbl_bs_str}"
        );
    }
    let parsed_outer: serde_json::Value =
        serde_json::from_str(dbl_bs_str).expect("outer JSON must remain valid");
    let inner_json: serde_json::Value =
        serde_json::from_str(parsed_outer["stdout"].as_str().unwrap())
            .expect("inner double-encoded JSON must remain valid");
    assert_eq!(inner_json["client_secret"], "[REDACTED]");
    assert_eq!(inner_json["api_key"], "[REDACTED]");
    assert_eq!(inner_json["Authorization"], "[REDACTED]");
    assert_eq!(inner_json["X-Api-Key"], "[REDACTED]");
    assert_eq!(
        inner_json["Cookie"],
        r#"sid="[REDACTED]"; theme=[REDACTED]"#
    );
    assert_eq!(inner_json["Set-Cookie"], r#"sess="[REDACTED]"; HttpOnly"#);

    // 7. JSON-embedded shell/env double-quoted assignments (`KEY=\"secret\"`) and quoted headers.
    let shell_in_json = json!({
        "stderr": "export AWS_SECRET_ACCESS_KEY=\"shell_aws_sec\"\nOIDC_CLIENT_SECRET=\"shell_oidc_sec\"\nX-Api-Key: \"shell_x_api\"\nAuthorization: \"shell_opaque_auth\"\nWEBHOOK_SECRET=\"shell_whsec\""
    })
    .to_string();
    let shell_res = redactor.redact_str(&shell_in_json);
    let shell_str = shell_res.redacted_str().unwrap();
    for secret in [
        "shell_aws_sec",
        "shell_oidc_sec",
        "shell_x_api",
        "shell_opaque_auth",
        "shell_whsec",
    ] {
        assert!(
            !shell_str.contains(secret),
            "JSON-embedded shell/header leaked `{secret}`: {shell_str}"
        );
    }
    let _: serde_json::Value = serde_json::from_str(shell_str)
        .expect("redacted JSON-embedded shell log must remain valid");

    // 8. Nested JSON objects propagate parent sensitive context & HAR-style header objects.
    let nested_meta = json!({
        "client_secret": { "value": "nested_opaque_secret", "previous": ["prev_sec_1"] },
        "Authorization": { "raw": "nested_opaque_auth" },
        "headers": [
            { "name": "Authorization", "value": "har_opaque_auth" },
            { "name": "Cookie", "value": "sid=har_cookie_sec" },
            { "name": "Content-Type", "value": "application/json" }
        ]
    });
    let (nested_redacted, nested_count, _) = redactor.redact_json_value(&nested_meta);
    assert!(nested_count >= 5);
    assert_eq!(nested_redacted["client_secret"]["value"], "[REDACTED]");
    assert_eq!(
        nested_redacted["client_secret"]["previous"][0],
        "[REDACTED]"
    );
    assert_eq!(nested_redacted["Authorization"]["raw"], "[REDACTED]");
    assert_eq!(nested_redacted["headers"][0]["value"], "[REDACTED]");
    assert_eq!(nested_redacted["headers"][1]["value"], "sid=[REDACTED]");
    assert_eq!(nested_redacted["headers"][2]["value"], "application/json");
    assert_eq!(redactor.redact_json_value(&nested_redacted).1, 0);

    // 9. Unified sensitive suffix coverage (including `access_token`, `refresh_token`, `id_token`,
    //    `auth_token`, `pwd`, `webhook_secret`, `signing_secret`, and hyphenated keys).
    let unified_json = json!({
        "access_token": "uni_access_1",
        "refresh_token": "uni_refresh_2",
        "id_token": "uni_id_3",
        "auth_token": "uni_auth_4",
        "pwd": "uni_pwd_5",
        "webhook_secret": "uni_wh_6",
        "signing_secret": "uni_sig_7",
        "client-secret": "uni_hyphen_8",
        "access-token": "uni_hyphen_9"
    })
    .to_string();
    let unified_str = redactor.redact_str(&unified_json);
    let unified_text = unified_str.redacted_str().unwrap();
    for secret in [
        "uni_access_1",
        "uni_refresh_2",
        "uni_id_3",
        "uni_auth_4",
        "uni_pwd_5",
        "uni_wh_6",
        "uni_sig_7",
        "uni_hyphen_8",
        "uni_hyphen_9",
    ] {
        assert!(
            !unified_text.contains(secret),
            "unified sensitive key leaked `{secret}`: {unified_text}"
        );
    }

    // 10. Empty Cookie / Digest value at end of JSON string must not corrupt surrounding JSON.
    let empty_cookie_json = r#"{"log": "Cookie: sid=", "other": "visible_val"}"#;
    let empty_cookie_out = redactor.redact_str(empty_cookie_json);
    let empty_cookie_parsed: serde_json::Value =
        serde_json::from_str(empty_cookie_out.redacted_str().unwrap())
            .expect("empty cookie at end of JSON string must remain valid JSON");
    assert_eq!(empty_cookie_parsed["other"], "visible_val");

    let empty_digest_json = r#"{"log": "Authorization: Digest username=", "other": "visible_val"}"#;
    let empty_digest_out = redactor.redact_str(empty_digest_json);
    let empty_digest_parsed: serde_json::Value =
        serde_json::from_str(empty_digest_out.redacted_str().unwrap())
            .expect("empty digest at end of JSON string must remain valid JSON");
    assert_eq!(empty_digest_parsed["other"], "visible_val");

    // 11. Google API key followed by a hyphen-delimited suffix must still be redacted.
    let google_hyphen = format!(
        "key=AIza{}-us-east1 AIza{}-end",
        "B".repeat(35),
        "C".repeat(35)
    );
    let google_out = redactor.redact_str(&google_hyphen);
    let google_str = google_out.redacted_str().unwrap();
    assert!(!google_str.contains("AIza"));
    assert!(google_str.contains("-us-east1"));
    assert!(google_str.contains("-end"));

    // 12. Structured JSON/NDJSON artifact payloads run key-aware redaction (HAR headers, HAR 1.2
    //     cookies, nested sensitive objects) and stay valid JSON.
    let json_har_payload = json!({
        "headers": [
            { "key": "h1", "name": "Authorization", "value": "opaque_har_body_secret" },
            { "name": "X-Api-Key", "value": "opaque_har_xapi" }
        ],
        "cookies": [
            { "name": "session_id", "value": "opaque_har_cookie_val", "path": "/" }
        ],
        "client_secret": { "value": "nested_body_secret" }
    })
    .to_string();
    let stored_har = store
        .put_artifact(PutArtifactRequest::new(
            sample_scope(),
            ArtifactKind::FinalEvidence,
            "har.json",
            ArtifactPayload::json(json_har_payload),
        ))
        .await
        .expect("put structured JSON artifact");
    let got_har = store
        .get_artifact(&stored_har.object_key, Some(&stored_har.sha256))
        .await
        .expect("get structured JSON artifact");
    let got_har_str = got_har.as_utf8().unwrap();
    for secret in [
        "opaque_har_body_secret",
        "opaque_har_xapi",
        "opaque_har_cookie_val",
        "nested_body_secret",
    ] {
        assert!(
            !got_har_str.contains(secret),
            "JSON body leaked `{secret}`: {got_har_str}"
        );
    }
    let parsed_har: serde_json::Value =
        serde_json::from_str(got_har_str).expect("redacted JSON artifact must remain valid JSON");
    assert_eq!(parsed_har["headers"][0]["value"], "[REDACTED]");
    assert_eq!(parsed_har["cookies"][0]["name"], "session_id");
    assert_eq!(parsed_har["cookies"][0]["value"], "[REDACTED]");
    assert_eq!(parsed_har["cookies"][0]["path"], "/");
    assert_eq!(parsed_har["client_secret"]["value"], "[REDACTED]");

    let ndjson_payload = format!(
        "{}\n{}\n",
        json!({"headers": [{"name": "Authorization", "value": "ndjson_har_secret"}]}),
        json!({"client_secret": {"value": "ndjson_nested_secret"}})
    );
    let stored_ndjson = store
        .put_artifact(PutArtifactRequest::new(
            sample_scope(),
            ArtifactKind::VerboseToolLog,
            "events.ndjson",
            ArtifactPayload::ndjson(ndjson_payload),
        ))
        .await
        .expect("put ndjson artifact");
    let got_ndjson = store
        .get_artifact(&stored_ndjson.object_key, Some(&stored_ndjson.sha256))
        .await
        .expect("get ndjson artifact");
    let got_ndjson_str = got_ndjson.as_utf8().unwrap();
    assert!(!got_ndjson_str.contains("ndjson_har_secret"));
    assert!(!got_ndjson_str.contains("ndjson_nested_secret"));
    for line in got_ndjson_str.lines() {
        let _: serde_json::Value =
            serde_json::from_str(line).expect("each redacted NDJSON line must be valid JSON");
    }

    // 13. Single-backslash JSON escapes (`\t`, `\u0041`, `\/`) inside `\"...\"` values.
    let single_esc_cases = [
        (r#"{"stderr":"export API_KEY=\"tok\t123\""}"#, "tok"),
        (
            r#"{"stderr":"Authorization: \"opaque\tsecret\""}"#,
            "opaque",
        ),
        (
            r#"{"stderr":"X-Api-Key: \"key\u0041secret\""}"#,
            "u0041secret",
        ),
        (
            r#"{"stderr":"Cookie: \"sid=ck_secret;\ttheme=dark\""}"#,
            "ck_secret",
        ),
    ];
    for (raw, needle) in single_esc_cases {
        let out = redactor.redact_str(raw);
        let text = out.redacted_str().unwrap();
        assert!(
            !text.contains(needle),
            "single-backslash escape case leaked `{needle}`: {text}"
        );
        let _: serde_json::Value =
            serde_json::from_str(text).expect("redacted JSON must remain valid");
    }

    // 14. Pretty-printed JSON with empty `Authorization: Digest username=` before newline + `}`.
    let pretty_empty_digest = "{\n  \"log\": \"Authorization: Digest username=\"\n}";
    let pretty_out = redactor.redact_str(pretty_empty_digest);
    let pretty_parsed: serde_json::Value = serde_json::from_str(pretty_out.redacted_str().unwrap())
        .expect("pretty-printed empty Digest JSON must remain valid JSON");
    assert!(pretty_parsed["log"].is_string());

    // 15. Unix working-directory `PWD=/workspace` and `pwd: /app` are preserved while actual
    //     password assignments (`pwd=secret123`, `DB_PWD=secret456`, ODBC `PWD=secret`) are scrubbed.
    let pwd_log = concat!(
        "PWD=/workspace\n",
        "pwd: /app\n",
        "pwd=my_plain_pwd_1\n",
        "DB_PWD=my_db_pwd_2\n",
        "Server=db;UID=sa;PWD=odbc_secret_val;\n",
        r#"{"stdout":"{\"PWD\":\"/workspace\"}"}"#,
        "\n",
    );
    let pwd_out = redactor.redact_str(pwd_log);
    let pwd_str = pwd_out.redacted_str().unwrap();
    assert!(
        pwd_str.contains("PWD=/workspace"),
        "unexpectedly scrubbed PWD: {pwd_str}"
    );
    assert!(
        pwd_str.contains("pwd: /app"),
        "unexpectedly scrubbed pwd path: {pwd_str}"
    );
    assert!(
        pwd_str.contains(r#"\"PWD\":\"/workspace\""#),
        "unexpectedly scrubbed escaped-JSON PWD path: {pwd_str}"
    );
    assert!(!pwd_str.contains("my_plain_pwd_1"));
    assert!(!pwd_str.contains("my_db_pwd_2"));
    assert!(
        !pwd_str.contains("odbc_secret_val"),
        "ODBC uppercase PWD leaked: {pwd_str}"
    );
    let upper_pwd_json = redactor.redact_json_str(r#"{"PWD":"json_upper_pwd_secret"}"#);
    assert!(
        !upper_pwd_json
            .redacted_str()
            .unwrap()
            .contains("json_upper_pwd_secret"),
        "JSON uppercase PWD leaked"
    );

    // 16. Duplicate JSON keys in both JSON and NDJSON never bypass redaction via raw pass-through.
    for dup_payload in [
        r#"{"password":"dup_opaque_secret","password":""}"#,
        r#"{"log":"ghp_dupSecretToken0123456789","log":"ok"}"#,
        r#"{"a":"sk-live-dupSecretKey0123456789","\u0061":"ok"}"#,
    ] {
        let json_res = redactor.redact_json_str(dup_payload);
        let json_out = json_res.redacted_str().unwrap();
        for leaked in [
            "dup_opaque_secret",
            "ghp_dupSecretToken0123456789",
            "sk-live-dupSecretKey0123456789",
        ] {
            assert!(
                !json_out.contains(leaked),
                "duplicate JSON key leaked `{leaked}`: {json_out}"
            );
        }
        let _: serde_json::Value =
            serde_json::from_str(json_out).expect("redacted duplicate-key JSON must be valid");
    }
    let dup_ndjson = concat!(
        r#"{"password":"ndjson_dup_secret","password":""}"#,
        "\n",
        r#"{"a":"sk-live-ndjsonDupSecret12345","\u0061":"ok"}"#,
        "\n",
    );
    let dup_ndjson_out = redactor.redact_ndjson_str(dup_ndjson);
    let dup_ndjson_str = dup_ndjson_out.redacted_str().unwrap();
    assert!(!dup_ndjson_str.contains("ndjson_dup_secret"));
    assert!(!dup_ndjson_str.contains("sk-live-ndjsonDupSecret12345"));

    // 17. Multiline non-JSON secrets (PEM, HTTP obs-fold, multiline extra secrets) inside NDJSON
    //     are accumulated across contiguous non-JSON lines and fully redacted.
    let multiline_extra = "MULTI_LINE_PART_ONE\nMULTI_LINE_PART_TWO";
    let ndjson_redactor = Redactor::with_extra_secrets([multiline_extra]);
    let mixed_ndjson = concat!(
        r#"{"headers":[{"name":"Authorization","value":"line1_opaque_secret"}]}"#,
        "\n",
        "-----BEGIN PRIVATE KEY-----\n",
        "MIIEvQIBADANBgkqhkiG9w0BAQEFAASCBKcwggSjAgEAAoIBAQC9secretpemline1\n",
        "-----END PRIVATE KEY-----\n",
        "Authorization: Bearer\n",
        "  obs_fold_ndjson_token_999\n",
        "MULTI_LINE_PART_ONE\n",
        "MULTI_LINE_PART_TWO\n",
        r#"{"ok":true}"#,
        "\n",
    );
    let mixed_out = ndjson_redactor.redact_ndjson_str(mixed_ndjson);
    let mixed_str = mixed_out.redacted_str().unwrap();
    for secret in [
        "line1_opaque_secret",
        "secretpemline1",
        "obs_fold_ndjson_token_999",
        "MULTI_LINE_PART_ONE",
        "MULTI_LINE_PART_TWO",
    ] {
        assert!(
            !mixed_str.contains(secret),
            "mixed NDJSON leaked `{secret}`: {mixed_str}"
        );
    }
    assert!(mixed_str.contains(r#"{"ok":true}"#));

    // 18. Numeric JSON credentials and numeric extra_secrets are scrubbed while benign numbers,
    //     booleans, and nulls remain untouched.
    let num_redactor = Redactor::with_extra_secrets(["778899"]);
    let num_json = json!({
        "password": 123456,
        "api_key": 987654321,
        "Authorization": 555444,
        "cookies": {
            "session_pin": 445566,
            "enabled": true,
            "empty": null
        },
        "pin_ref": 778899,
        "status": 200,
        "ok": true,
        "none": null
    })
    .to_string();
    let num_out = num_redactor.redact_json_str(&num_json);
    let num_parsed: serde_json::Value =
        serde_json::from_str(num_out.redacted_str().unwrap()).unwrap();
    assert_eq!(num_parsed["password"], "[REDACTED]");
    assert_eq!(num_parsed["api_key"], "[REDACTED]");
    assert_eq!(num_parsed["Authorization"], "[REDACTED]");
    assert_eq!(num_parsed["cookies"]["session_pin"], "[REDACTED]");
    assert_eq!(num_parsed["cookies"]["enabled"], true);
    assert!(num_parsed["cookies"]["empty"].is_null());
    assert_eq!(num_parsed["pin_ref"], "[REDACTED]");
    assert_eq!(num_parsed["status"], 200);
    assert_eq!(num_parsed["ok"], true);
    assert!(num_parsed["none"].is_null());

    // 19. Dictionary-shaped `"cookies"` maps and nested `"cookies"` containers redact all values
    //     while HAR 1.2 cookie objects still preserve non-value metadata (`name`, `domain`, `expires`).
    let cookie_shapes = json!({
        "cookies": {
            "session_id": "dict_cookie_secret",
            "csrf": "dict_csrf_secret",
            "request": [
                {
                    "name": "sid",
                    "value": "nested_har_cookie_secret",
                    "domain": "example.com",
                    "expires": 1700000000
                }
            ],
            "response": {
                "auth_cookie": "nested_map_cookie_secret"
            }
        }
    });
    let (cookie_redacted, _, _) = redactor.redact_json_value(&cookie_shapes);
    assert_eq!(cookie_redacted["cookies"]["session_id"], "[REDACTED]");
    assert_eq!(cookie_redacted["cookies"]["csrf"], "[REDACTED]");
    assert_eq!(cookie_redacted["cookies"]["request"][0]["name"], "sid");
    assert_eq!(
        cookie_redacted["cookies"]["request"][0]["value"],
        "[REDACTED]"
    );
    assert_eq!(
        cookie_redacted["cookies"]["request"][0]["domain"],
        "example.com"
    );
    assert_eq!(
        cookie_redacted["cookies"]["request"][0]["expires"],
        1700000000
    );
    assert_eq!(
        cookie_redacted["cookies"]["response"]["auth_cookie"],
        "[REDACTED]"
    );

    // 20. JSON-escaped `\n` / `\r` and triple-backslash `\\\n` / `\\\t` inside `\"...\"` values
    //     are redacted without leaking.
    let escaped_nl_cases = [
        (r#"{"stderr":"X-Api-Key: \"key\npart2\""}"#, "part2"),
        (r#"{"stderr":"export API_KEY=\"tok\r\n123\""}"#, "123"),
        (r#"{"stderr":"Authorization: \"opaque\nline2\""}"#, "line2"),
        (r#"{"stderr":"Cookie: \"sid=val\npart2\""}"#, "part2"),
        (r#"{"stderr":"export API_KEY=\"tok\\\n123\""}"#, "123"),
        (r#"{"stderr":"X-Api-Key: \"key\\\npart2\""}"#, "part2"),
        (
            r#"{"stderr":"Authorization: \"opaque\\\tsecret\""}"#,
            "secret",
        ),
        (r#"{"stderr":"Cookie: \"sid=ck\\\npart2\""}"#, "part2"),
    ];
    for (raw, needle) in escaped_nl_cases {
        let out = redactor.redact_str(raw);
        let text = out.redacted_str().unwrap();
        assert!(
            !text.contains(needle),
            "escaped newline/backslash inside \\\"...\\\" leaked `{needle}`: {text}"
        );
        let _: serde_json::Value =
            serde_json::from_str(text).expect("redacted escaped-newline JSON must be valid");
    }

    // 21. Dictionary-shaped `"cookies"` map that happens to include `"name"` and `"value"` keys
    //     alongside other cookies or nested containers must NOT drop cookie context on siblings.
    let colliding_cookie_map = json!({
        "cookies": {
            "name": "alice_cookie",
            "value": "one_cookie",
            "session_id": "sibling_opaque_secret",
            "request": [
                { "name": "sid", "value": "nested_har_secret", "httpOnly": true }
            ]
        }
    });
    let (colliding_redacted, _, _) = redactor.redact_json_value(&colliding_cookie_map);
    assert_eq!(colliding_redacted["cookies"]["name"], "[REDACTED]");
    assert_eq!(colliding_redacted["cookies"]["value"], "[REDACTED]");
    assert_eq!(colliding_redacted["cookies"]["session_id"], "[REDACTED]");
    assert_eq!(colliding_redacted["cookies"]["request"][0]["name"], "sid");
    assert_eq!(
        colliding_redacted["cookies"]["request"][0]["value"],
        "[REDACTED]"
    );
    assert_eq!(
        colliding_redacted["cookies"]["request"][0]["httpOnly"],
        true
    );

    // 22. Top-level JSON string NDJSON lines with `\uXXXX` escapes and JSON-escaped multiline
    //     extra secrets are decoded and redacted cleanly.
    let escaped_ndjson_redactor =
        Redactor::with_extra_secrets(["opaque_esc_secret", multiline_extra]);
    let escaped_ndjson = concat!(
        r#""op\u0061que_esc_secret""#,
        "\n",
        r#""ghp_\u0061bcdefghijklmnop""#,
        "\n",
        r#""MULTI_LINE_PART_ONE\nMULTI_LINE_PART_TWO""#,
        "\n",
    );
    let escaped_ndjson_out = escaped_ndjson_redactor.redact_ndjson_str(escaped_ndjson);
    let escaped_ndjson_str = escaped_ndjson_out.redacted_str().unwrap();
    for secret in [
        "opaque_esc_secret",
        "op\\u0061que_esc_secret",
        "ghp_abcdefghijklmnop",
        "ghp_\\u0061bcdefghijklmnop",
        "MULTI_LINE_PART_ONE",
        "MULTI_LINE_PART_TWO",
    ] {
        assert!(
            !escaped_ndjson_str.contains(secret),
            "escaped top-level JSON string NDJSON leaked `{secret}`: {escaped_ndjson_str}"
        );
    }
    assert_eq!(escaped_ndjson_str.lines().count(), 3);
    for line in escaped_ndjson_str.lines() {
        assert_eq!(line, r#""[REDACTED]""#);
    }

    // 23. Container-shape + metadata value-type checks on HAR cookie entries: direct `"cookies"`
    //     objects and array entries with non-boolean `"session"` or nested `"url"` objects never
    //     drop cookie redaction, while valid HAR/CDP cookie objects preserve typed metadata.
    let typed_cookie_cases = json!({
        "direct_map": {
            "cookies": {
                "name": "alice_direct",
                "value": "one_direct",
                "session": "opaque_session_secret"
            }
        },
        "bad_type_array": {
            "cookies": [
                {
                    "name": "alice_arr",
                    "value": "one_arr",
                    "session": "array_session_secret"
                },
                {
                    "name": "bob_arr",
                    "value": "two_arr",
                    "url": { "auth_cookie": "nested_url_secret" }
                },
                {
                    "name": "real_har",
                    "value": "real_har_secret",
                    "session": true,
                    "httpOnly": true,
                    "partitionKey": {
                        "topLevelSite": "https://example.com",
                        "hasCrossSiteAncestor": false
                    }
                },
                {
                    "name": "bad_pk_har",
                    "value": "bad_pk_val",
                    "partitionKey": {
                        "topLevelSite": "https://example.com",
                        "session": "pk_opaque_session_secret"
                    }
                }
            ]
        }
    });
    let (typed_redacted, _, _) = redactor.redact_json_value(&typed_cookie_cases);
    assert_eq!(
        typed_redacted["direct_map"]["cookies"]["name"],
        "[REDACTED]"
    );
    assert_eq!(
        typed_redacted["direct_map"]["cookies"]["value"],
        "[REDACTED]"
    );
    assert_eq!(
        typed_redacted["direct_map"]["cookies"]["session"],
        "[REDACTED]"
    );
    assert_eq!(
        typed_redacted["bad_type_array"]["cookies"][0]["session"],
        "[REDACTED]"
    );
    assert_eq!(
        typed_redacted["bad_type_array"]["cookies"][1]["url"]["auth_cookie"],
        "[REDACTED]"
    );
    assert_eq!(
        typed_redacted["bad_type_array"]["cookies"][2]["name"],
        "real_har"
    );
    assert_eq!(
        typed_redacted["bad_type_array"]["cookies"][2]["value"],
        "[REDACTED]"
    );
    assert_eq!(
        typed_redacted["bad_type_array"]["cookies"][2]["session"],
        true
    );
    assert_eq!(
        typed_redacted["bad_type_array"]["cookies"][2]["partitionKey"]["topLevelSite"],
        "https://example.com"
    );
    assert_eq!(
        typed_redacted["bad_type_array"]["cookies"][3]["partitionKey"]["session"],
        "[REDACTED]"
    );

    // 24. Single- and double-encoded JSON RFC 6265 quoted cookie values with escaped inner quotes
    //     must redact the full cookie value through the closing quote without leaking trailing text.
    let single_enc_inner_quote =
        serde_json::to_string(&json!({ "cookie": r#"sid="tok\"inner_rest""# })).unwrap();
    let single_enc_out = redactor.redact_str(&single_enc_inner_quote);
    let single_enc_str = single_enc_out.redacted_str().unwrap();
    assert!(
        !single_enc_str.contains("tok") && !single_enc_str.contains("inner_rest"),
        "single-encoded escaped inner quote cookie leaked: {single_enc_str}"
    );
    let _: serde_json::Value = serde_json::from_str(single_enc_str)
        .expect("redacted single-encoded inner-quote cookie JSON must be valid");

    let double_enc_inner_quote = serde_json::to_string(&json!({
        "log": serde_json::to_string(&json!({ "cookie": r#"sid="dbl_tok\"dbl_rest""# })).unwrap()
    }))
    .unwrap();
    let double_enc_out = redactor.redact_str(&double_enc_inner_quote);
    let double_enc_str = double_enc_out.redacted_str().unwrap();
    assert!(
        !double_enc_str.contains("dbl_tok") && !double_enc_str.contains("dbl_rest"),
        "double-encoded escaped inner quote cookie leaked: {double_enc_str}"
    );
    let _: serde_json::Value = serde_json::from_str(double_enc_str)
        .expect("redacted double-encoded inner-quote cookie JSON must be valid");

    // 25. Multiline extra secrets containing a standalone double-quoted JSON string line inside
    //     NDJSON stay contiguous in the raw path and are completely redacted.
    let quoted_mid_secret = "PART_ONE_SECRET\n\"opaque_middle_secret\"\nPART_TWO_SECRET";
    let quoted_mid_redactor = Redactor::with_extra_secrets([quoted_mid_secret]);
    let quoted_mid_ndjson = format!("{{\"ok\":true}}\n{quoted_mid_secret}\n{{\"done\":true}}\n");
    let quoted_mid_out = quoted_mid_redactor.redact_ndjson_str(&quoted_mid_ndjson);
    let quoted_mid_str = quoted_mid_out.redacted_str().unwrap();
    for needle in ["PART_ONE_SECRET", "opaque_middle_secret", "PART_TWO_SECRET"] {
        assert!(
            !quoted_mid_str.contains(needle),
            "multiline extra secret with quoted middle line leaked `{needle}`: {quoted_mid_str}"
        );
    }
    assert!(quoted_mid_str.contains(r#"{"ok":true}"#));
    assert!(quoted_mid_str.contains(r#"{"done":true}"#));

    // 26. Partially overlapping multiline extra secrets on valid JSON NDJSON lines must not drop
    //     redaction for unrelated structured JSON credentials (`\uXXXX` keys, cookie maps) on the
    //     remainder of those lines, while preserving adjacent clean JSON lines.
    let partial_redactor = Redactor::with_extra_secrets(["BEGIN_ML\n{", "}\nEND_ML"]);
    let partial_ndjson = concat!(
        "BEGIN_ML\n",
        r#"{"\u0061uthorization":"opaque_auth_overlap"}"#,
        "\n",
        r#"{"ok":true}"#,
        "\n",
        r#"{"cookies":{"sid":"opaque_cookie_overlap"}}"#,
        "\n",
        "END_ML\n",
        r#"{"done":true}"#,
        "\n",
    );
    let partial_out = partial_redactor.redact_ndjson_str(partial_ndjson);
    let partial_str = partial_out.redacted_str().unwrap();
    for secret in [
        "BEGIN_ML",
        "END_ML",
        "opaque_auth_overlap",
        "opaque_cookie_overlap",
    ] {
        assert!(
            !partial_str.contains(secret),
            "partially overlapping multiline NDJSON leaked `{secret}`: {partial_str}"
        );
    }
    assert!(partial_str.contains(r#"{"ok":true}"#));
    assert!(partial_str.contains(r#"{"done":true}"#));
}

#[tokio::test]
async fn redaction_prevents_dos_and_closes_camelcase_auth_cookie_url_and_download_edge_cases() {
    let redactor = Redactor::new();

    // 1. Linear-time guarantee on repeated unspaced prefixes (no O(n^2) re-scanning).
    for prefix in ["Authorization: Digest ", "x-api-key:", "authorization:"] {
        let repeated = prefix.repeat(5_000);
        let started = std::time::Instant::now();
        let res = redactor.redact_str(&repeated);
        let elapsed = started.elapsed();
        assert!(
            elapsed < std::time::Duration::from_secs(2),
            "prefix `{prefix}` took {elapsed:?} (expected linear time)"
        );
        assert!(res.redaction_count > 0);
    }

    // 2. Large text redaction (>= 64 KiB) offloaded via `spawn_blocking` in `put_artifact`.
    let mem_store = ArtifactStore::from_config(&ObjectStoreConfig {
        backend: ObjectStoreBackend::Memory,
        endpoint: None,
        region: None,
        bucket: None,
        prefix: "large-test".to_string(),
        access_key_id: None,
        secret_access_key: None,
        local_dir: None,
        log_retention_days: 90,
    })
    .expect("memory store");
    let mut big_log = "ok log line without secrets\n".repeat(3_000);
    big_log.push_str("Authorization: Bearer big_offloaded_secret_999\n");
    assert!(big_log.len() >= 64 * 1024);
    let stored_big = mem_store
        .put_artifact(PutArtifactRequest::new(
            sample_scope(),
            ArtifactKind::VerboseToolLog,
            "big.log",
            ArtifactPayload::plain_text(big_log),
        ))
        .await
        .expect("put large text artifact");
    let got_big = mem_store
        .get_artifact(&stored_big.object_key, Some(&stored_big.sha256))
        .await
        .expect("get large text artifact");
    assert!(
        !got_big
            .as_utf8()
            .unwrap()
            .contains("big_offloaded_secret_999")
    );
    assert!(got_big.as_utf8().unwrap().contains(REDACTED_PLACEHOLDER));

    // 3. camelCase credential keys in both JSON and text logs.
    let camel_json = json!({
        "applicationKey": "b2_app_key_camel_1",
        "applicationKeyId": "b2_app_key_id_camel_2",
        "authorizationToken": "b2_auth_tok_camel_3",
        "secretAccessKey": "aws_sec_camel_4",
        "accessKeyId": "aws_id_camel_5",
        "sessionToken": "aws_sess_camel_6",
        "accessToken": "oauth_acc_camel_7",
        "refreshToken": "oauth_ref_camel_8",
        "idToken": "oidc_id_camel_9",
        "clientSecret": "oauth_cli_camel_10",
        "apiKey": "prov_api_camel_11",
        "privateKey": "pem_priv_camel_12",
        "dbPassword": "pg_db_pass_camel_13",
        "safeField": "keep_me_visible"
    })
    .to_string();
    let camel_json_out = redactor.redact_json_str(&camel_json);
    let camel_parsed: serde_json::Value =
        serde_json::from_str(camel_json_out.redacted_str().unwrap()).unwrap();
    for key in [
        "applicationKey",
        "applicationKeyId",
        "authorizationToken",
        "secretAccessKey",
        "accessKeyId",
        "sessionToken",
        "accessToken",
        "refreshToken",
        "idToken",
        "clientSecret",
        "apiKey",
        "privateKey",
        "dbPassword",
    ] {
        assert_eq!(
            camel_parsed[key], REDACTED_PLACEHOLDER,
            "camelCase JSON key `{key}` was not redacted: {camel_parsed}"
        );
    }
    assert_eq!(camel_parsed["safeField"], "keep_me_visible");

    let camel_text = concat!(
        "applicationKey=txt_camel_1\n",
        "applicationKeyId=txt_camel_2\n",
        "authorizationToken=txt_camel_3\n",
        "secretAccessKey=txt_camel_4\n",
        "accessKeyId=txt_camel_5\n",
        "sessionToken=txt_camel_6\n",
        "accessToken=txt_camel_7\n",
        "refreshToken=txt_camel_8\n",
        "idToken=txt_camel_9\n",
        "clientSecret=txt_camel_10\n",
        "apiKey=txt_camel_11\n",
        "privateKey=txt_camel_12\n",
        "dbPassword=txt_camel_13\n",
        "rapidtoken=keep_non_secret_word\n",
    );
    let camel_text_out = redactor.redact_str(camel_text);
    let camel_text_str = camel_text_out.redacted_str().unwrap();
    for idx in 1..=13 {
        let needle = format!("txt_camel_{idx}");
        assert!(
            !camel_text_str.contains(&needle),
            "camelCase text secret `{needle}` leaked: {camel_text_str}"
        );
    }
    assert!(camel_text_str.contains("rapidtoken=keep_non_secret_word"));

    // 4. Unquoted `Authorization:` leaks: non-allowlisted schemes, Token token="...", quoted
    //    Bearer "...", and RFC 7230 obs-fold headers.
    let auth_cases = concat!(
        "Authorization: SSWS okta_ssws_secret_1\n",
        "Authorization: OAuth oauth_header_secret_2\n",
        "Authorization: Bot discord_bot_secret_3\n",
        "Authorization: Hawk id=\"hawk_id_4\", mac=\"hawk_mac_5\"\n",
        "Authorization: AWS akia_legacy_6:aws_sig_7\n",
        "Authorization: CustomScheme custom_part_8 custom_part_9\n",
        "Authorization: Token token=\"rails_token_secret_10\"\n",
        "Authorization: Bearer \"quoted_bearer_secret_11\"\n",
        "Authorization:\r\n  obs_fold_auth_secret_12\n",
        "X-Api-Key:\r\n  obs_fold_xapi_secret_13\n",
    );
    let auth_out = redactor.redact_str(auth_cases);
    let auth_str = auth_out.redacted_str().unwrap();
    for secret in [
        "okta_ssws_secret_1",
        "oauth_header_secret_2",
        "discord_bot_secret_3",
        "hawk_id_4",
        "hawk_mac_5",
        "akia_legacy_6",
        "aws_sig_7",
        "custom_part_8",
        "custom_part_9",
        "rails_token_secret_10",
        "quoted_bearer_secret_11",
        "obs_fold_auth_secret_12",
        "obs_fold_xapi_secret_13",
    ] {
        assert!(
            !auth_str.contains(secret),
            "Authorization header case leaked `{secret}`: {auth_str}"
        );
    }
    assert!(auth_str.contains("Authorization: SSWS [REDACTED]"));
    assert!(auth_str.contains("Authorization: Token [REDACTED]"));
    assert!(auth_str.contains("Authorization: Bearer [REDACTED]"));

    // 5. Cookie / Set-Cookie truncation, space after `=`, cookie-octets, nameless cookies, and
    //    comma-combined Set-Cookie headers preserving Expires=<day>, <date>.
    let cookie_cases = concat!(
        "Cookie: sid= spaced_cookie_secret_1; csrf= \"quoted_spaced_secret_2\"\n",
        "Cookie: complex=a,b)c'd<e>f}g_secret_3; next=after_complex_4\n",
        "Cookie: first=first_val_5; nameless_second_secret_6; third=third_val_7\n",
        "Set-Cookie: sid=sc_val_8; Expires=Wed, 21 Oct 2026 07:28:00 GMT; HttpOnly, csrf=sc_val_9; Path=/; Secure\n",
        "Set-Cookie: sid=sc_val_10; Expires=Thu, 22 Oct 2026 07:28:00 GMT, csrf=sc_val_11; Path=/\n",
    );
    let cookie_out = redactor.redact_str(cookie_cases);
    let cookie_str = cookie_out.redacted_str().unwrap();
    for secret in [
        "spaced_cookie_secret_1",
        "quoted_spaced_secret_2",
        "g_secret_3",
        "after_complex_4",
        "first_val_5",
        "nameless_second_secret_6",
        "third_val_7",
        "sc_val_8",
        "sc_val_9",
        "sc_val_10",
        "sc_val_11",
    ] {
        assert!(
            !cookie_str.contains(secret),
            "Cookie/Set-Cookie case leaked `{secret}`: {cookie_str}"
        );
    }
    assert!(cookie_str.contains("Expires=Wed, 21 Oct 2026 07:28:00 GMT; HttpOnly"));
    assert!(cookie_str.contains("Expires=Thu, 22 Oct 2026 07:28:00 GMT"));
    assert!(cookie_str.contains("csrf=[REDACTED]; Path=/; Secure"));

    // 6. Long URL schemes (16..=32 chars) and `#`, `&amp;`, `\u0026` query/fragment delimiters.
    let url_cases = concat!(
        "dsn1=postgresql+asyncpg://app:asyncpg_pw_secret@db.internal:5432/dispatch\n",
        "dsn2=postgresql+psycopg2://app:psycopg_pw_secret@db.internal:5432/dispatch\n",
        "frag=https://example.com/cb#access_token=frag_tok_secret&state=safe_state\n",
        "html=https://example.com/cb?foo=1&amp;client_secret=html_ent_secret&amp;bar=2\n",
        r#"{"url":"https://example.com/cb?foo=1\u0026code=json_u26_secret\u0026ok=1"}"#,
        "\n",
    );
    let url_out = redactor.redact_str(url_cases);
    let url_str = url_out.redacted_str().unwrap();
    for secret in [
        "asyncpg_pw_secret",
        "psycopg_pw_secret",
        "frag_tok_secret",
        "html_ent_secret",
        "json_u26_secret",
    ] {
        assert!(
            !url_str.contains(secret),
            "URL/query delimiter case leaked `{secret}`: {url_str}"
        );
    }
    assert!(url_str.contains("&state=safe_state"));

    // 7. GIF dimension cap (rejects > 2048x2048 upfront) while small valid GIF succeeds.
    let mut oversized_gif = b"GIF89a".to_vec();
    oversized_gif.extend_from_slice(&2049u16.to_le_bytes()); // logical screen width = 2049
    oversized_gif.extend_from_slice(&1u16.to_le_bytes()); // height = 1
    oversized_gif.extend_from_slice(&[0x00, 0x00, 0x00]); // packed, bg, aspect
    oversized_gif.extend_from_slice(&[0x2C, 0, 0, 0, 0]);
    oversized_gif.extend_from_slice(&2049u16.to_le_bytes());
    oversized_gif.extend_from_slice(&1u16.to_le_bytes());
    oversized_gif.extend_from_slice(&[0x00, 0x02, 0x02, 0x4C, 0x01, 0x00, 0x3B]);
    assert!(matches!(
        mem_store
            .put_artifact(PutArtifactRequest::new(
                sample_scope(),
                ArtifactKind::FinalEvidence,
                "huge.gif",
                ArtifactPayload::binary(oversized_gif, "image/gif"),
            ))
            .await,
        Err(StorageError::BinarySignatureMismatch { .. })
    ));

    // 8. `get_artifact` download size cap + S3 error-body credential scrubbing.
    let small_read_dir = TempDir::new().expect("temp dir");
    let writer_cfg = ObjectStoreConfig {
        backend: ObjectStoreBackend::Local,
        endpoint: None,
        region: None,
        bucket: None,
        prefix: "cap-test".to_string(),
        access_key_id: None,
        secret_access_key: None,
        local_dir: Some(small_read_dir.path().to_string_lossy().into_owned()),
        log_retention_days: 90,
    };
    let writer = ArtifactStore::from_config(&writer_cfg).expect("writer store");
    let stored_2kb = writer
        .put_artifact(PutArtifactRequest::new(
            sample_scope(),
            ArtifactKind::FinalEvidence,
            "payload.txt",
            ArtifactPayload::plain_text("x".repeat(2_048)),
        ))
        .await
        .expect("put 2 KiB artifact");
    let strict_reader = ArtifactStore::from_config_with_options(
        &writer_cfg,
        ArtifactStoreOptions {
            max_artifact_bytes: 512,
            max_binary_artifact_bytes: 512,
            ..ArtifactStoreOptions::default()
        },
    )
    .expect("strict reader");
    let dl_err = strict_reader
        .get_artifact(&stored_2kb.object_key, None)
        .await
        .expect_err("download exceeding max_artifact_bytes must fail");
    assert!(
        matches!(dl_err, StorageError::PayloadTooLarge { max_bytes: 512, .. }),
        "expected PayloadTooLarge, got {dl_err:?}"
    );
    drop(small_read_dir);

    // S3 error-body credential scrubbing: mock S3 returns 403/500 containing raw credentials.
    let leaked_b2_key = "005test_error_key_id_abc";
    let leaked_b2_secret = "K005errorBodyB2AppSecretXYZ987654";
    let err_app = Router::new().fallback({
        let body = format!(
            "<Error><Code>AccessDenied</Code><Message>Failed for key {leaked_b2_key} secret {leaked_b2_secret} Authorization: Bearer err_body_bearer_99</Message></Error>"
        );
        move || {
            let body = body.clone();
            async move { (StatusCode::FORBIDDEN, body) }
        }
    });
    let err_listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind err mock");
    let err_addr = err_listener.local_addr().expect("local addr");
    let err_task = tokio::spawn(async move {
        let _ = axum::serve(err_listener, err_app).await;
    });
    let err_cfg = ObjectStoreConfig {
        backend: ObjectStoreBackend::S3,
        endpoint: Some(format!("http://{err_addr}")),
        region: Some("us-west-004".to_string()),
        bucket: Some("dispatch-err-test".to_string()),
        prefix: "err-prefix".to_string(),
        access_key_id: Some(leaked_b2_key.to_string()),
        secret_access_key: Some(leaked_b2_secret.to_string()),
        local_dir: None,
        log_retention_days: 90,
    };
    let err_store = ArtifactStore::from_config(&err_cfg).expect("err s3 store");
    let s3_err = err_store
        .put_artifact(PutArtifactRequest::new(
            sample_scope(),
            ArtifactKind::FinalEvidence,
            "fail.txt",
            ArtifactPayload::plain_text("hello"),
        ))
        .await
        .expect_err("mock S3 403 should fail");
    let err_msg = format!("{s3_err} {s3_err:?}");
    for forbidden in [leaked_b2_key, leaked_b2_secret, "err_body_bearer_99"] {
        assert!(
            !err_msg.contains(forbidden),
            "S3 StorageError leaked `{forbidden}`: {err_msg}"
        );
    }
    err_task.abort();

    // 9. Multiple Cookie/Set-Cookie headers on the same physical line (JSON-escaped newlines and
    //    multi-field JSON) plus RFC 7230 obs-fold Cookie headers.
    let multi_cookie_same_line = concat!(
        r#"{"stderr":"Cookie: sid=same_line_ck_1\nSet-Cookie: sess=same_line_ck_2; HttpOnly"}"#,
        "\n",
        r#"{"a":"Cookie: \"quoted_ck_a\"","b":"Cookie: sid=same_line_ck_3"}"#,
        "\n",
        "Cookie:\r\n  sid=obs_fold_ck_4\n",
    );
    let multi_ck_out = redactor.redact_str(multi_cookie_same_line);
    let multi_ck_str = multi_ck_out.redacted_str().unwrap();
    for secret in [
        "same_line_ck_1",
        "same_line_ck_2",
        "quoted_ck_a",
        "same_line_ck_3",
        "obs_fold_ck_4",
    ] {
        assert!(
            !multi_ck_str.contains(secret),
            "multi-cookie/obs-fold case leaked `{secret}`: {multi_ck_str}"
        );
    }
    for line in multi_ck_str.lines().take(2) {
        let _: serde_json::Value =
            serde_json::from_str(line).expect("multi-cookie JSON line must remain valid");
    }

    // 10. Embedded serialized JSON inside `field_context == None` JSON string leaves.
    let embedded_json_doc = json!({
        "stdout": r#"{"cookies":{"sid":"embedded_cookie_secret"}}"#,
        "har_trace": r#"[{"name":"Authorization","value":"embedded_har_auth"}]"#,
        "escaped_key": r#"{"\u0070assword":"embedded_u70_secret"}"#
    })
    .to_string();
    let embedded_out = redactor.redact_json_str(&embedded_json_doc);
    let embedded_str = embedded_out.redacted_str().unwrap();
    for secret in [
        "embedded_cookie_secret",
        "embedded_har_auth",
        "embedded_u70_secret",
    ] {
        assert!(
            !embedded_str.contains(secret),
            "embedded JSON string leaked `{secret}`: {embedded_str}"
        );
    }
    let _: serde_json::Value =
        serde_json::from_str(embedded_str).expect("redacted embedded JSON doc must remain valid");

    // 11. Folded multi-parameter `Authorization` headers, folded quoted `X-Api-Key`, JSON-escaped
    //     `\n` obs-fold quoted values, and NDJSON indented obs-fold quoted continuation lines.
    let folded_cases = concat!(
        "Authorization: Digest username=\"alice\",\r\n  response=\"folded_digest_resp_1\"\r\nHost: example.com\n",
        "X-Api-Key:\r\n  \"folded_xapi_dq_2\"\n",
        "X-Api-Key:\n  'folded_xapi_sq_3'\n",
        r#"{"log":"Authorization:\n  'json_obs_fold_sq_4'"}"#,
        "\n",
        r#"{"log":"X-Api-Key:\n  \"json_obs_fold_dq_5\""}"#,
        "\n",
    );
    let folded_out = redactor.redact_str(folded_cases);
    let folded_str = folded_out.redacted_str().unwrap();
    for secret in [
        "folded_digest_resp_1",
        "folded_xapi_dq_2",
        "folded_xapi_sq_3",
        "json_obs_fold_sq_4",
        "json_obs_fold_dq_5",
    ] {
        assert!(
            !folded_str.contains(secret),
            "obs-fold case leaked `{secret}`: {folded_str}"
        );
    }
    assert!(folded_str.contains("Host: example.com"));

    let ndjson_obs_fold = "Authorization:\n  \"ndjson_obs_fold_quoted_secret\"\n{\"ok\":true}\n";
    let ndjson_obs_out = redactor.redact_ndjson_str(ndjson_obs_fold);
    let ndjson_obs_str = ndjson_obs_out.redacted_str().unwrap();
    assert!(
        !ndjson_obs_str.contains("ndjson_obs_fold_quoted_secret"),
        "NDJSON obs-fold quoted continuation leaked: {ndjson_obs_str}"
    );
    assert!(ndjson_obs_str.contains(r#"{"ok":true}"#));

    // 12. Colon-less HTTP(S) URL userinfo tokens (git/CI deploy tokens) redacted without breaking
    //     benign `ssh://git@github.com/...` or `@`-path URLs.
    let url_tok_input = concat!(
        "clone=https://glpat-abc123secret@gitlab.com/org/repo.git\n",
        "deploy=https://my_deploy_token_99@github.com/org/repo.git\n",
        "ssh=ssh://git@github.com/org/repo.git\n",
        "path=https://example.com/@handle/repo\n",
    );
    let url_tok_out = redactor.redact_str(url_tok_input);
    let url_tok_str = url_tok_out.redacted_str().unwrap();
    assert!(!url_tok_str.contains("glpat-abc123secret"));
    assert!(!url_tok_str.contains("my_deploy_token_99"));
    assert!(url_tok_str.contains("https://[REDACTED]@gitlab.com/org/repo.git"));
    assert!(url_tok_str.contains("https://[REDACTED]@github.com/org/repo.git"));
    assert!(url_tok_str.contains("ssh://git@github.com/org/repo.git"));
    assert!(url_tok_str.contains("https://example.com/@handle/repo"));

    // 13. Unstructured/unparsed text formats (`text/yaml`, `text/csv`) fail closed until
    //     dedicated structured redaction exists.
    for unsupported_ct in ["text/yaml", "application/yaml", "text/csv"] {
        assert!(
            matches!(
                mem_store
                    .put_artifact(PutArtifactRequest::new(
                        sample_scope(),
                        ArtifactKind::FinalEvidence,
                        "data.txt",
                        ArtifactPayload::Text {
                            bytes: b"password: secret".to_vec(),
                            content_type: unsupported_ct.to_string(),
                        },
                    ))
                    .await,
                Err(StorageError::UnsupportedContentType { .. })
            ),
            "expected UnsupportedContentType for `{unsupported_ct}`"
        );
    }

    // 14. Indented NDJSON objects after blank lines or `Authorization:` still receive structured
    //     JSON redaction (never bypassed by `obs-fold` buffering).
    let indented_ndjson = concat!(
        "\n",
        r#"  {"\u0070assword":"ind_pw_secret","cookies":{"sid":"ind_ck_secret"}}"#,
        "\n",
        "Authorization:\n",
        r#"  {"\u0070assword":"auth_ind_pw_secret"}"#,
        "\n",
    );
    let indented_out = redactor.redact_ndjson_str(indented_ndjson);
    let indented_str = indented_out.redacted_str().unwrap();
    for secret in ["ind_pw_secret", "ind_ck_secret", "auth_ind_pw_secret"] {
        assert!(
            !indented_str.contains(secret),
            "indented NDJSON object leaked `{secret}`: {indented_str}"
        );
    }

    // 15. Root-path HTTP(S) URLs with `@` in query or fragment are NOT falsely corrupted.
    let benign_at_urls = concat!(
        "q=https://example.com?email=alice@example.org\n",
        "f=https://example.com#section@2\n",
        "p=https://example.com:8443?email=bob@example.org\n",
    );
    let benign_at_out = redactor.redact_str(benign_at_urls);
    assert_eq!(benign_at_out.redacted_str().unwrap(), benign_at_urls);
    assert_eq!(benign_at_out.redaction_count, 0);

    // 16. Mid-value `obs-fold` on `X-Amz-Security-Token` and `X-Api-Key` redacts continuation
    //     lines while preserving subsequent headers and same-line trailing fields.
    let mid_fold_input = concat!(
        "X-Amz-Security-Token: amz_part1\r\n  amz_part2\r\nHost: example.com\n",
        r#"{"log":"X-Api-Key: xapi_part1\n  xapi_part2\nnext=ok"}"#,
        "\n",
        "X-Api-Key: single_line_key status=200\n",
    );
    let mid_fold_out = redactor.redact_str(mid_fold_input);
    let mid_fold_str = mid_fold_out.redacted_str().unwrap();
    for secret in [
        "amz_part1",
        "amz_part2",
        "xapi_part1",
        "xapi_part2",
        "single_line_key",
    ] {
        assert!(
            !mid_fold_str.contains(secret),
            "mid-value obs-fold header leaked `{secret}`: {mid_fold_str}"
        );
    }
    assert!(mid_fold_str.contains("Host: example.com"));
    assert!(mid_fold_str.contains("status=200"));

    // 17. Structural JSON `extra_secrets` inside embedded JSON strings and over-nested embedded
    //     JSON beyond `MAX_EMBEDDED_JSON_DEPTH` both fail closed.
    let blob_redactor = Redactor::with_extra_secrets([
        r#"{"opaque":"blob_secret_1"}"#,
        r#"{"opaque": "spaced_blob_secret_2"}"#,
    ]);
    let blob_doc = json!({
        "a": r#"{"opaque":"blob_secret_1"}"#,
        "b": r#"{"opaque": "spaced_blob_secret_2"}"#,
    })
    .to_string();
    let blob_out = blob_redactor.redact_json_str(&blob_doc);
    let blob_str = blob_out.redacted_str().unwrap();
    assert!(!blob_str.contains("blob_secret_1"));
    assert!(!blob_str.contains("spaced_blob_secret_2"));

    let mut deep = r#"{"\u0070assword":"deep_nested_secret"}"#.to_string();
    for _ in 0..5 {
        deep = json!({ "wrapped": deep }).to_string();
    }
    let deep_out = redactor.redact_json_str(&deep);
    let deep_str = deep_out.redacted_str().unwrap();
    assert!(
        !deep_str.contains("deep_nested_secret"),
        "over-nested embedded JSON leaked secret: {deep_str}"
    );

    // 18. Folded comma-combined `Set-Cookie` headers redact both cookies while keeping attributes.
    let folded_sc = concat!(
        "Set-Cookie: sid=fold_sc_1; Path=/,\r\n  session=fold_sc_2; HttpOnly\n",
        r#"{"log":"Set-Cookie: sid=fold_sc_3; Path=/,\n  session=fold_sc_4; HttpOnly"}"#,
        "\n",
    );
    let folded_sc_out = redactor.redact_str(folded_sc);
    let folded_sc_str = folded_sc_out.redacted_str().unwrap();
    for secret in ["fold_sc_1", "fold_sc_2", "fold_sc_3", "fold_sc_4"] {
        assert!(
            !folded_sc_str.contains(secret),
            "folded comma-combined Set-Cookie leaked `{secret}`: {folded_sc_str}"
        );
    }
    assert!(folded_sc_str.contains("Path=/"));
    assert!(folded_sc_str.contains("HttpOnly"));

    // 19. Log-prefixed / timestamped NDJSON folded headers with quoted continuations AND indented
    //     embedded-JSON strings under foldable headers.
    let prefixed_ndjson = concat!(
        "INFO Authorization:\n",
        "  \"prefixed_auth_secret\"\n",
        "2026-06-15T12:00:00Z X-Api-Key:\n",
        "  \"ts_xapi_secret\"\n",
        "X-Api-Key: k1_head\n",
        "  \"{\\\"\\\\u0070assword\\\":\\\"ind_emb_pw_secret\\\"}\"\n",
        "{\"ok\":true}\n",
    );
    let prefixed_out = redactor.redact_ndjson_str(prefixed_ndjson);
    let prefixed_str = prefixed_out.redacted_str().unwrap();
    for secret in [
        "prefixed_auth_secret",
        "ts_xapi_secret",
        "k1_head",
        "ind_emb_pw_secret",
    ] {
        assert!(
            !prefixed_str.contains(secret),
            "prefixed/embedded NDJSON obs-fold leaked `{secret}`: {prefixed_str}"
        );
    }
    assert!(prefixed_str.contains(r#"{"ok":true}"#));

    // 20. Structural JSON `extra_secrets` on top-level JSON, NDJSON lines, and canonicalized
    //     whitespace / key-order / `\uXXXX` formatting variants.
    let canon_redactor = Redactor::with_extra_secrets([r#"{"b": 2, "opaque": "canon_secret"}"#]);
    for payload in [
        r#"{"opaque":"canon_secret","b":2}"#,
        r#"{"\u006fpaque":"canon_secret","b":2}"#,
    ] {
        let top_out = canon_redactor.redact_json_str(payload);
        assert!(
            !top_out.redacted_str().unwrap().contains("canon_secret"),
            "top-level structural extra_secret leaked on `{payload}`: {}",
            top_out.redacted_str().unwrap()
        );
        let nd_out = canon_redactor.redact_ndjson_str(&format!("{payload}\n{{\"ok\":true}}\n"));
        let nd_str = nd_out.redacted_str().unwrap();
        assert!(
            !nd_str.contains("canon_secret"),
            "NDJSON structural extra_secret leaked on `{payload}`: {nd_str}"
        );
        assert!(nd_str.contains(r#"{"ok":true}"#));
        let emb_out = canon_redactor.redact_json_str(&json!({ "blob": payload }).to_string());
        assert!(
            !emb_out.redacted_str().unwrap().contains("canon_secret"),
            "embedded canonical extra_secret leaked on `{payload}`: {}",
            emb_out.redacted_str().unwrap()
        );
    }

    // 21. `scan_token_with_obs_fold_len` boundary handling: trailing fold before delimiter/EOF
    //     does not corrupt JSON/next line, and trailing spaces before a valid fold still scrub
    //     the continuation line.
    let fold_boundary_json = r#"{"log":"X-Api-Key: secret_tail_1\n\t"}"#;
    let fold_boundary_out = redactor.redact_str(fold_boundary_json);
    let fold_boundary_str = fold_boundary_out.redacted_str().unwrap();
    assert!(!fold_boundary_str.contains("secret_tail_1"));
    let parsed_fb: serde_json::Value = serde_json::from_str(fold_boundary_str)
        .expect("trailing \\n\\t in JSON X-Api-Key must remain valid JSON");
    assert_eq!(parsed_fb["log"], "X-Api-Key: [REDACTED]\n\t");

    let next_line_preserve = "X-Api-Key: secret_tail_2\n  }\n";
    let next_line_out = redactor.redact_str(next_line_preserve);
    let next_line_str = next_line_out.redacted_str().unwrap();
    assert!(!next_line_str.contains("secret_tail_2"));
    assert!(next_line_str.contains("\n  }\n"));

    let space_before_fold = "X-Api-Key: sp_part1 \r\n  sp_part2\r\nHost: ok.example\n";
    let space_before_out = redactor.redact_str(space_before_fold);
    let space_before_str = space_before_out.redacted_str().unwrap();
    assert!(!space_before_str.contains("sp_part1"));
    assert!(!space_before_str.contains("sp_part2"));
    assert!(space_before_str.contains("Host: ok.example"));

    // 22. Raw quoted sensitive/Authorization header values with mid-value `obs-fold`.
    let folded_quoted = concat!(
        "X-Api-Key: \"fq_part1\r\n  fq_part2\"\nHost: ok1\n",
        "X-Api-Key: 'fsq_part1\r\n  fsq_part2'\nHost: ok2\n",
        "Authorization: \"faq_part1\r\n  faq_part2\"\nHost: ok3\n",
    );
    let folded_quoted_out = redactor.redact_str(folded_quoted);
    let folded_quoted_str = folded_quoted_out.redacted_str().unwrap();
    for secret in [
        "fq_part1",
        "fq_part2",
        "fsq_part1",
        "fsq_part2",
        "faq_part1",
        "faq_part2",
    ] {
        assert!(
            !folded_quoted_str.contains(secret),
            "mid-value folded quoted header leaked `{secret}`: {folded_quoted_str}"
        );
    }
    assert!(folded_quoted_str.contains("Host: ok1"));
    assert!(folded_quoted_str.contains("Host: ok2"));
    assert!(folded_quoted_str.contains("Host: ok3"));

    // 23. Indented `\uXXXX`-escaped JSON scalar strings after log-prefixed foldable headers
    //     (where same-line trailing metadata stops the header scanner before the fold, so NDJSON
    //     scalar decoding must still scrub `\uXXXX` secrets while keeping benign scalars intact).
    let scalar_redactor = Redactor::with_extra_secrets(["opaque_scalar_secret"]);
    let scalar_ndjson = concat!(
        "INFO X-Api-Key: head_tok status=200\n",
        "  \"\\u006fpaque_scalar_secret\"\n",
        "  \"dsp_\\u0077rk_leakedToken12345\"\n",
        "  \"keep_benign_scalar\"\n",
    );
    let scalar_out = scalar_redactor.redact_ndjson_str(scalar_ndjson);
    let scalar_str = scalar_out.redacted_str().unwrap();
    assert!(!scalar_str.contains("head_tok"));
    assert!(!scalar_str.contains("opaque_scalar_secret"));
    assert!(!scalar_str.contains("006fpaque"));
    assert!(!scalar_str.contains("leakedToken12345"));
    assert!(scalar_str.contains("keep_benign_scalar"));

    // 24. Non-JSON `extra_secrets` containing punctuation (`user:supersecret`) redact only their
    //     matching leaf and preserve sibling JSON/NDJSON fields.
    let colon_redactor = Redactor::with_extra_secrets(["user:supersecret"]);
    let colon_json_out = colon_redactor.redact_json_str(r#"{"ok":true,"note":"user:supersecret"}"#);
    let colon_parsed: serde_json::Value =
        serde_json::from_str(colon_json_out.redacted_str().unwrap()).unwrap();
    assert_eq!(colon_parsed["ok"], true);
    assert_eq!(colon_parsed["note"], REDACTED_PLACEHOLDER);

    let colon_nd_out =
        colon_redactor.redact_ndjson_str("{\"ok\":true,\"note\":\"user:supersecret\"}\n");
    let colon_nd_parsed: serde_json::Value =
        serde_json::from_str(colon_nd_out.redacted_str().unwrap().trim()).unwrap();
    assert_eq!(colon_nd_parsed["ok"], true);
    assert_eq!(colon_nd_parsed["note"], REDACTED_PLACEHOLDER);

    // 25. Empty quoted header values (`""` / `''`) do not eat trailing same-line fields.
    let empty_quoted = concat!(
        "X-Api-Key: \"\" status=200\n",
        "Authorization: '' request_id=abc\n",
        "Cookie: \"\" request_id=def\n",
    );
    let empty_quoted_out = redactor.redact_str(empty_quoted);
    assert_eq!(empty_quoted_out.redacted_str().unwrap(), empty_quoted);

    // 26. Mid-value folded quoted `Cookie:` header preserves balanced quotes and following lines.
    let folded_cookie_q = "Cookie: \"sid=fold_ck_1\r\n  fold_ck_2\"\nHost: ok_ck\n";
    let folded_cookie_out = redactor.redact_str(folded_cookie_q);
    let folded_cookie_str = folded_cookie_out.redacted_str().unwrap();
    assert!(!folded_cookie_str.contains("fold_ck_1"));
    assert!(!folded_cookie_str.contains("fold_ck_2"));
    assert!(folded_cookie_str.contains("Cookie: \"sid=[REDACTED]\"\nHost: ok_ck\n"));

    // 27. Structural `extra_secrets` with redacted sibling (`count > 0`) and JSON-structured
    //     credential blobs containing built-in sensitive keys (`api_key`).
    let frag_redactor = Redactor::with_extra_secrets([r#""note": "opaque_frag_secret""#]);
    let frag_out = frag_redactor
        .redact_json_str(r#"{"note": "opaque_frag_secret", "Authorization": "Bearer other_tok"}"#);
    let frag_str = frag_out.redacted_str().unwrap();
    assert!(
        !frag_str.contains("opaque_frag_secret"),
        "non-JSON structural fragment leaked when sibling redacted: {frag_str}"
    );
    assert!(!frag_str.contains("other_tok"));

    let sa_secret = r#"{"account_id":"secret-acct-99","api_key":"k123456"}"#;
    let sa_redactor = Redactor::with_extra_secrets([sa_secret]);
    let sa_top_out = sa_redactor.redact_json_str(sa_secret);
    let sa_top_str = sa_top_out.redacted_str().unwrap();
    assert!(!sa_top_str.contains("secret-acct-99"));
    assert!(!sa_top_str.contains("k123456"));

    let sa_nested_out = sa_redactor.redact_json_str(&format!(r#"{{"ok":true,"sa":{sa_secret}}}"#));
    let sa_nested_parsed: serde_json::Value =
        serde_json::from_str(sa_nested_out.redacted_str().unwrap()).unwrap();
    assert_eq!(sa_nested_parsed["ok"], true);
    assert_eq!(sa_nested_parsed["sa"], REDACTED_PLACEHOLDER);

    // 28. Empty quotes immediately followed by RFC 7230 `obs-fold` still redact continuation.
    let empty_fold = concat!(
        "X-Api-Key: \"\"\r\n  leaked_xapi_fold\n",
        "Authorization: ''\r\n  leaked_auth_fold\n",
        "Cookie: \"\"\r\n  sid=leaked_ck_fold_1\n",
        "Cookie: \\\"\\\"\r\n  sid=leaked_ck_fold_2\n",
    );
    let empty_fold_out = redactor.redact_str(empty_fold);
    let empty_fold_str = empty_fold_out.redacted_str().unwrap();
    for secret in [
        "leaked_xapi_fold",
        "leaked_auth_fold",
        "leaked_ck_fold_1",
        "leaked_ck_fold_2",
    ] {
        assert!(
            !empty_fold_str.contains(secret),
            "empty quote + obs-fold leaked `{secret}`: {empty_fold_str}"
        );
    }

    // 29. Bare `"`, `\\"`, and `\` + literal `\n` inside quoted / escaped-quoted headers never
    //     cause unquoted fallback to be skipped while single-line quoted regex rejects them.
    let malformed_quoted_cases = [
        (
            r#"{"a": "Cookie: \"sid=bare_q_secret_1", "b": "x=\"y\""}"#,
            "bare_q_secret_1",
        ),
        (r#"Cookie: \"sid="bare_q_secret_2"\""#, "bare_q_secret_2"),
        (
            r#"Cookie: \"sid=dbl_bs_secret_3\\" foo \"bar\""#,
            "dbl_bs_secret_3",
        ),
        (
            "Cookie: \\\"sid=esc_nl_part1\\\n  esc_nl_part2\\\"",
            "esc_nl_part2",
        ),
        (
            "X-Api-Key: \"q_bs_nl_1\\\n  q_bs_nl_2\"\nHost: ok_bs\n",
            "q_bs_nl_2",
        ),
        (
            "Authorization: \"auth_bs_nl_1\\\n  auth_bs_nl_2\"\n",
            "auth_bs_nl_2",
        ),
        ("Cookie: \"sid=ck_bs_nl_1\\\n  ck_bs_nl_2\"\n", "ck_bs_nl_2"),
    ];
    for (raw, needle) in malformed_quoted_cases {
        let out = redactor.redact_str(raw);
        let text = out.redacted_str().unwrap();
        assert!(
            !text.contains(needle),
            "malformed/folded quoted case leaked `{needle}`: {text}"
        );
    }

    // 30. Direct `redact_json_value` (used for `request.metadata`) catches non-JSON structural
    //     fragments, AND dual-occurrence structural + leaf copies do not suppress structural fallback.
    let meta_frag_redactor = Redactor::with_extra_secrets([r#""note":"meta_frag_secret""#]);
    let (meta_frag_val, meta_frag_cnt, meta_frag_cats) =
        meta_frag_redactor.redact_json_value(&json!({ "note": "meta_frag_secret" }));
    assert_eq!(meta_frag_val, REDACTED_PLACEHOLDER);
    assert!(meta_frag_cnt >= 1);
    assert!(meta_frag_cats.contains(&RedactionCategory::ExtraSecret));

    let dual_redactor = Redactor::with_extra_secrets([r#""note": "dual_frag_secret""#]);
    let dual_out = dual_redactor.redact_json_str(
        r#"{"note": "dual_frag_secret", "copy": "\"note\": \"dual_frag_secret\""}"#,
    );
    assert!(
        !dual_out
            .redacted_str()
            .unwrap()
            .contains("dual_frag_secret"),
        "dual structural + leaf occurrence leaked: {}",
        dual_out.redacted_str().unwrap()
    );

    // 31. Non-empty quoted / escaped-quoted values immediately followed by `obs-fold`, plus
    //     malformed/folded escaped-quoted `X-Api-Key` fallbacks.
    let round14_fold_cases = [
        (
            "X-Api-Key: \"a\"\r\n  leaked_nonempty_xapi\n",
            "leaked_nonempty_xapi",
        ),
        (
            "Authorization: 'a'\r\n  leaked_nonempty_auth\n",
            "leaked_nonempty_auth",
        ),
        (
            "Cookie: \"sid=a\"\r\n  sid2=leaked_nonempty_ck\n",
            "leaked_nonempty_ck",
        ),
        (
            "Cookie: \\\"sid=a\\\"\r\n  sid2=leaked_nonempty_esc_ck\n",
            "leaked_nonempty_esc_ck",
        ),
        (
            "X-Api-Key: \\\"\\\"\r\n  leaked_xapi_esc_fold\n",
            "leaked_xapi_esc_fold",
        ),
        ("X-Api-Key: \\\"esc_part1\\\n  esc_part2\\\"\n", "esc_part2"),
        (
            "X-Api-Key: \\\"esc_bare\"esc_quote\\\"\nHost: ok_esc\n",
            "esc_quote",
        ),
    ];
    for (raw, needle) in round14_fold_cases {
        let out = redactor.redact_str(raw);
        let text = out.redacted_str().unwrap();
        assert!(
            !text.contains(needle),
            "Round 14 folded/escaped-quoted case leaked `{needle}`: {text}"
        );
    }

    // 32. Direct `redact_json_value` catches spaced non-JSON structural fragments (preserving
    //     spaces inside string literals) without over-redacting sibling fields for leaf secrets.
    let spaced_meta_redactor = Redactor::with_extra_secrets([r#""note": "meta_spaced_secret""#]);
    let (spaced_meta_val, spaced_meta_cnt, spaced_meta_cats) =
        spaced_meta_redactor.redact_json_value(&json!({ "note": "meta_spaced_secret" }));
    assert_eq!(spaced_meta_val, REDACTED_PLACEHOLDER);
    assert!(spaced_meta_cnt >= 1);
    assert!(spaced_meta_cats.contains(&RedactionCategory::ExtraSecret));

    let spaced_inner_redactor = Redactor::with_extra_secrets([r#""note": "hello world secret""#]);
    let (spaced_inner_val, _, _) =
        spaced_inner_redactor.redact_json_value(&json!({ "note": "hello world secret" }));
    assert_eq!(spaced_inner_val, REDACTED_PLACEHOLDER);

    let leaf_punct_redactor = Redactor::with_extra_secrets(["user: supersecret"]);
    let (leaf_punct_val, _, _) =
        leaf_punct_redactor.redact_json_value(&json!({ "ok": true, "note": "user: supersecret" }));
    assert_eq!(leaf_punct_val["ok"], true);
    assert_eq!(leaf_punct_val["note"], REDACTED_PLACEHOLDER);

    // 33. Quoted / escaped-quoted continuations after `obs-fold`, single quotes inside malformed
    //     escaped-quoted auth/API-key headers, and bare `"` inside malformed escaped-quoted cookies.
    let round15_cases = [
        (
            "X-Api-Key: \"a\"\r\n  \"leaked_after_fold_xapi\"\nHost: ok_r15_1\n",
            "leaked_after_fold_xapi",
            Some("Host: ok_r15_1"),
        ),
        (
            "Authorization: 'a'\r\n  'leaked_after_fold_auth'\nHost: ok_r15_2\n",
            "leaked_after_fold_auth",
            Some("Host: ok_r15_2"),
        ),
        (
            "Cookie: \"sid=a\"\r\n  \"sid2=leaked_after_fold_ck\"\nHost: ok_r15_3\n",
            "leaked_after_fold_ck",
            Some("Host: ok_r15_3"),
        ),
        (
            "X-Api-Key:\r\n  \\\"abc'leaked_sq_fold\\\"\nHost: ok_r15_4\n",
            "leaked_sq_fold",
            Some("Host: ok_r15_4"),
        ),
        (
            "X-Api-Key: \\\"esc_part1'leaked_sq_bs\\\n  esc_part2\\\"\nHost: ok_r15_5\n",
            "leaked_sq_bs",
            Some("Host: ok_r15_5"),
        ),
        (
            "Authorization: \\\"a\\\"\r\n  'leaked_esc_auth_fold'\nHost: ok_r15_6\n",
            "leaked_esc_auth_fold",
            Some("Host: ok_r15_6"),
        ),
        (
            "Cookie: \\\"sid=abc\"leaked_cookie_bare_q\\\"\nHost: ok_r15_7\n",
            "leaked_cookie_bare_q",
            Some("Host: ok_r15_7"),
        ),
        (
            "Cookie: \\\"sid=dbl_bs_secret\\\\\"; sid2=leaked_after_dbl_bs\\\"\nHost: ok_r15_8\n",
            "leaked_after_dbl_bs",
            Some("Host: ok_r15_8"),
        ),
        (
            r#"{"h": "X-Api-Key: \"a\"\r\n  \"leaked_json_fold\"", "ok": true}"#,
            "leaked_json_fold",
            Some(r#""ok": true"#),
        ),
    ];
    for (raw, secret, preserved) in round15_cases {
        let out = redactor.redact_str(raw);
        let text = out.redacted_str().unwrap();
        assert!(
            !text.contains(secret),
            "Round 15 case leaked `{secret}`: {text}"
        );
        if let Some(keep) = preserved {
            assert!(
                text.contains(keep),
                "Round 15 case over-redacted `{keep}`: {text}"
            );
        }
    }

    // 34. All structural fragment quote-state shapes and JSON escape/control normalization in
    //     `redact_json_value`, without false-positiving on mismatched string spaces.
    let round16_meta_cases: &[(&str, serde_json::Value)] = &[
        (
            r#"hello world", "note": "opaque_r16_1"#,
            json!({ "a": "hello world", "note": "opaque_r16_1" }),
        ),
        (
            r#"true, "note": "opaque_r16_2"#,
            json!({ "a": true, "note": "opaque_r16_2" }),
        ),
        (
            r#"1, "note": "opaque_r16_3"#,
            json!({ "a": 1, "note": "opaque_r16_3" }),
        ),
        (
            r#"}, "note": "opaque_r16_4"#,
            json!({ "a": {}, "note": "opaque_r16_4" }),
        ),
        (
            r#"", "note": "opaque_r16_5""#.strip_prefix('"').expect("strip leading quote"),
            json!({ "a": "x", "note": "opaque_r16_5" }),
        ),
        (
            r#""url": "https:\/\/example.com\/r16_secret""#,
            json!({ "url": "https://example.com/r16_secret" }),
        ),
        (
            r#""note": "r16_secret\u0021""#,
            json!({ "note": "r16_secret!" }),
        ),
        (
            "\"note\": \"r16_tab\tsecret\"",
            json!({ "note": "r16_tab\tsecret" }),
        ),
    ];
    for (frag, payload) in round16_meta_cases {
        let frag_r = Redactor::with_extra_secrets([*frag]);
        let (val, cnt, cats) = frag_r.redact_json_value(payload);
        assert_eq!(
            val, REDACTED_PLACEHOLDER,
            "Round 16 structural fragment `{frag}` leaked in {payload}"
        );
        assert!(cnt >= 1);
        assert!(cats.contains(&RedactionCategory::ExtraSecret));
    }

    // Negative check: `"note":"a b"` must NOT falsely redact `{"note":"ab"}`.
    let non_match_r = Redactor::with_extra_secrets([r#""note":"a b""#]);
    let (non_match_val, non_match_cnt, _) = non_match_r.redact_json_value(&json!({ "note": "ab" }));
    assert_eq!(non_match_val, json!({ "note": "ab" }));
    assert_eq!(non_match_cnt, 0);

    // 35. Round 16 header edge cases: `,`/`}`/`]` inside quoted continuations & mid-value bare
    //     quotes, explicit `in_escaped_quote` tracking (mid-header bypasses + no single-quote
    //     over-redaction), folded continuations after RFC 6265 quoted cookie values without `;`,
    //     and unquoted sensitive headers followed by folded quoted/escaped-quoted continuations.
    let round16_header_cases = [
        (
            "X-Api-Key: \"a\"\r\n  \",opaque_r16_comma\"\nHost: ok_r16_1\n",
            "opaque_r16_comma",
            "Host: ok_r16_1",
        ),
        (
            "X-Api-Key: \"a\"\r\n  \"}opaque_r16_brace\"\nHost: ok_r16_2\n",
            "opaque_r16_brace",
            "Host: ok_r16_2",
        ),
        (
            "X-Api-Key: \"a\"\r\n  \"]opaque_r16_bracket\"\nHost: ok_r16_3\n",
            "opaque_r16_bracket",
            "Host: ok_r16_3",
        ),
        (
            "Cookie: \"sid=a\"\r\n  \"}sid2=opaque_r16_ck_brace\"\nHost: ok_r16_4\n",
            "opaque_r16_ck_brace",
            "Host: ok_r16_4",
        ),
        (
            "Cookie: \\\"sid=abc\",leaked_r16_bare_comma\\\"\nHost: ok_r16_5\n",
            "leaked_r16_bare_comma",
            "Host: ok_r16_5",
        ),
        (
            "X-Api-Key: \"a\"\r\n  \\\"abc'leaked_r16_fold_sq\\\"\nHost: ok_r16_6\n",
            "leaked_r16_fold_sq",
            "Host: ok_r16_6",
        ),
        (
            "Authorization: Token token=\\\"abc'leaked_r16_param_sq\\\"\nHost: ok_r16_7\n",
            "leaked_r16_param_sq",
            "Host: ok_r16_7",
        ),
        (
            "Cookie: sid=1; sid2=\\\"abc\"leaked_r16_mid_cookie\\\"\nHost: ok_r16_8\n",
            "leaked_r16_mid_cookie",
            "Host: ok_r16_8",
        ),
        (
            "Cookie: sid=1; sid2=\\\"dbl_bs\\\\\"; sid3=leaked_r16_mid_dbl_bs\\\"\nHost: ok_r16_9\n",
            "leaked_r16_mid_dbl_bs",
            "Host: ok_r16_9",
        ),
        (
            "{'h': 'X-Api-Key: \\\"r16_sq_a\\\"\\r\\n  \\\"r16_sq_b\\\"', 'ok': true}",
            "r16_sq_b",
            "'ok': true",
        ),
        (
            "Cookie: sid=\"a\"\r\n  \"sid2=leaked_r16_after_q_ck\"\nHost: ok_r16_11\n",
            "leaked_r16_after_q_ck",
            "Host: ok_r16_11",
        ),
        (
            "Cookie: sid=\\\"a\\\"\r\n  \\\"sid2=leaked_r16_after_esc_ck\\\"\nHost: ok_r16_12\n",
            "leaked_r16_after_esc_ck",
            "Host: ok_r16_12",
        ),
        (
            "X-Api-Key: part1\r\n  \"leaked_r16_unq_fold_dq\"\nHost: ok_r16_13\n",
            "leaked_r16_unq_fold_dq",
            "Host: ok_r16_13",
        ),
        (
            "X-Api-Key: part1\r\n  'leaked_r16_unq_fold_sq'\nHost: ok_r16_14\n",
            "leaked_r16_unq_fold_sq",
            "Host: ok_r16_14",
        ),
        (
            "X-Api-Key: part1\r\n  \\\"leaked_r16_unq_fold_esc\\\"\nHost: ok_r16_15\n",
            "leaked_r16_unq_fold_esc",
            "Host: ok_r16_15",
        ),
    ];
    for (raw, secret, keep) in round16_header_cases {
        let out = redactor.redact_str(raw);
        let text = out.redacted_str().unwrap();
        assert!(
            !text.contains(secret),
            "Round 16 header case leaked `{secret}`: {text}"
        );
        assert!(
            text.contains(keep),
            "Round 16 header case over-redacted `{keep}`: {text}"
        );
    }

    // 36. Round 17: container-aware closing-quote handling eliminates raw-header bypasses (full-
    //     header skips and folded continuations with `},`, `}\r\n`, `, {`, `, [`, `, 123,`),
    //     preserves embedded JSON in log lines with trailing fields, and guards single-quoted
    //     containers after `obs-fold`.
    let round17_header_cases = [
        (
            "X-Api-Key: \"},part1\r\n  leaked_r17_full_skip\"\nHost: ok_r17_1\n",
            "leaked_r17_full_skip",
            "Host: ok_r17_1",
        ),
        (
            "X-Api-Key: \"a\"\r\n  \"},leaked_r17_brace_comma\"\nHost: ok_r17_2\n",
            "leaked_r17_brace_comma",
            "Host: ok_r17_2",
        ),
        (
            "X-Api-Key: \"a\"\r\n  \"}\r\n  leaked_r17_brace_fold\"\nHost: ok_r17_3\n",
            "leaked_r17_brace_fold",
            "Host: ok_r17_3",
        ),
        (
            "X-Api-Key: \"a\"\r\n  \", {\"leaked_r17_obj\"\nHost: ok_r17_4\n",
            "leaked_r17_obj",
            "Host: ok_r17_4",
        ),
        (
            "X-Api-Key: \"a\"\r\n  \", {\"k\": \"leaked_r17_obj_val\"\nHost: ok_r17_4b\n",
            "leaked_r17_obj_val",
            "Host: ok_r17_4b",
        ),
        (
            "X-Api-Key: \"a\"\r\n  \", [\"leaked_r17_arr\"\nHost: ok_r17_5\n",
            "leaked_r17_arr",
            "Host: ok_r17_5",
        ),
        (
            "X-Api-Key: \"a\"\r\n  \", 123, leaked_r17_num\"\nHost: ok_r17_6\n",
            "leaked_r17_num",
            "Host: ok_r17_6",
        ),
        (
            "X-Api-Key: part1\r\n  \", {\"leaked_r17_unq_obj\"\nHost: ok_r17_7\n",
            "leaked_r17_unq_obj",
            "Host: ok_r17_7",
        ),
        (
            "Cookie: \"sid=a\"\r\n  \", {\"leaked_r17_ck_obj\"\nHost: ok_r17_8\n",
            "leaked_r17_ck_obj",
            "Host: ok_r17_8",
        ),
        (
            r#"INFO {"h":"X-Api-Key: secret_r17_log\n  "} status=200"#,
            "secret_r17_log",
            r#""} status=200"#,
        ),
        (
            r#"INFO {"h":"Authorization: \"unclosed_r17_auth"} status=200"#,
            "unclosed_r17_auth",
            r#""} status=200"#,
        ),
        (
            r#"INFO {"h":"Cookie: \"sid=unclosed_r17_ck"} status=200"#,
            "unclosed_r17_ck",
            r#""} status=200"#,
        ),
        (
            r#"INFO {"h":"Authorization: 'unclosed_r17_sq"} status=200"#,
            "unclosed_r17_sq",
            r#""} status=200"#,
        ),
        (
            r#"{'h': 'X-Api-Key: secret_r17_sq1\n  ', 'ok': true}"#,
            "secret_r17_sq1",
            r#"', 'ok': true}"#,
        ),
        (
            r#"{'h': 'X-Api-Key: \"r17_sq_a\"\r\n  ', 'ok': true}"#,
            "r17_sq_a",
            r#"', 'ok': true}"#,
        ),
        (
            "Don't log X-Api-Key: '},part1\r\n  r17_apos_secret'\nHost: ok_r17_apos\n",
            "r17_apos_secret",
            "Host: ok_r17_apos",
        ),
    ];
    for (raw, secret, keep) in round17_header_cases {
        let out = redactor.redact_str(raw);
        let text = out.redacted_str().unwrap();
        assert!(
            !text.contains(secret),
            "Round 17 header case leaked `{secret}`: {text}"
        );
        assert!(
            text.contains(keep),
            "Round 17 header case over-redacted `{keep}`: {text}"
        );
    }

    // 37. Round 17: adjacent non-string tokens separated by whitespace in `extra_secrets` must
    //     not concatenate and falsely match unrelated numeric values in `redact_json_value`.
    let non_concat_1 = Redactor::with_extra_secrets([r#""k": 1 2"#]);
    let (nc1_val, nc1_cnt, _) = non_concat_1.redact_json_value(&json!({ "k": 12 }));
    assert_eq!(nc1_val, json!({ "k": 12 }));
    assert_eq!(nc1_cnt, 0);

    let non_concat_2 = Redactor::with_extra_secrets([r#""k": 1 .5"#]);
    let (nc2_val, nc2_cnt, _) = non_concat_2.redact_json_value(&json!({ "k": 1.5 }));
    assert_eq!(nc2_val, json!({ "k": 1.5 }));
    assert_eq!(nc2_cnt, 0);

    // 38. Round 18: monotonic O(n) enclosing-quote tracking on repeated single-line headers,
    //     symmetric backslash escapes + wrapper-boundary checks + comma successor validation,
    //     same-kind inner quoted parameter/cookie closing without premature stop, and bare `}` /
    //     opposite-quote characters inside active quoted containers.
    let repeated_single_line = "X-Api-Key: a ".repeat(20_000);
    let started = std::time::Instant::now();
    let repeated_out = redactor.redact_str(&repeated_single_line);
    let elapsed = started.elapsed();
    assert!(
        elapsed < std::time::Duration::from_secs(2),
        "repeated single-line X-Api-Key took {elapsed:?} (expected O(n))"
    );
    assert_eq!(repeated_out.redaction_count, 20_000);

    let round18_header_cases = [
        (
            "{\\\"ok\\\":true} X-Api-Key: \"},part1\r\n  leaked_r18_esc_prefix\"\nHost: ok_r18_1\n",
            "leaked_r18_esc_prefix",
            "Host: ok_r18_1",
        ),
        (
            "\\'tag\\' X-Api-Key: '},part1\r\n  leaked_r18_sq_prefix'\nHost: ok_r18_2\n",
            "leaked_r18_sq_prefix",
            "Host: ok_r18_2",
        ),
        (
            "note: 5\" X-Api-Key: \"},part1\r\n  leaked_r18_stray_num\"\nHost: ok_r18_3\n",
            "leaked_r18_stray_num",
            "Host: ok_r18_3",
        ),
        (
            "note: 5\" X-Api-Key: \", leaked_r18_stray_comma\nHost: ok_r18_4\n",
            "leaked_r18_stray_comma",
            "Host: ok_r18_4",
        ),
        (
            "log: \"unclosed X-Api-Key: \", leaked_r18_comma_succ\nHost: ok_r18_5\n",
            "leaked_r18_comma_succ",
            "Host: ok_r18_5",
        ),
        (
            "msg=\"Authorization: Digest realm=\"r\", response=\"secret_r18_hash\"\"",
            "secret_r18_hash",
            "msg=\"Authorization: Digest ",
        ),
        (
            "msg=\"Cookie: a=\"1\", sid=secret_r18_cookie\"",
            "secret_r18_cookie",
            "sid=[REDACTED]\"",
        ),
        (
            r#"{"h": "Authorization: Bearer tok}secret_r18_brace", "ok": true}"#,
            "secret_r18_brace",
            r#""ok": true}"#,
        ),
        (
            r#"{"h": "X-Api-Key: \"a\"\r\n  \"b\"}\r\n  leaked_r18_json_brace", "ok": true}"#,
            "leaked_r18_json_brace",
            r#""ok": true}"#,
        ),
        (
            r#"{"h": "Authorization: Bearer tok'secret_r18_sq", "ok": true}"#,
            "secret_r18_sq",
            r#""ok": true}"#,
        ),
        (
            r#"{'h': 'Cookie: sid=a"b; sid2=secret_r18_ck_dq', 'ok': true}"#,
            "secret_r18_ck_dq",
            r#"'ok': true}"#,
        ),
    ];
    for (raw, secret, keep) in round18_header_cases {
        let out = redactor.redact_str(raw);
        let text = out.redacted_str().unwrap();
        assert!(
            !text.contains(secret),
            "Round 18 header case leaked `{secret}`: {text}"
        );
        assert!(
            text.contains(keep),
            "Round 18 header case over-redacted `{keep}`: {text}"
        );
    }

    // 39. Round 19: wrapped plain unquoted sensitive headers (`X-Api-Key`, `X-Auth-Token`)
    //     containing opposite quotes or bare `}`, balanced same-line container validation and
    //     trailing-backslash EOL guard in `is_enclosing_quote_close`, and `crossed_raw_newline`
    //     mid-value bare quote continuation after an unclosed quote on line 1.
    let round19_header_cases = [
        (
            r#"{"h": "X-Api-Key: tok'r19_xapi_sq", "ok": true}"#,
            "r19_xapi_sq",
            r#""ok": true}"#,
        ),
        (
            r#"{"h": "X-Auth-Token: tok}r19_xauth_brace", "ok": true}"#,
            "r19_xauth_brace",
            r#""ok": true}"#,
        ),
        (
            r#"{'h': 'X-Api-Key: tok"r19_xapi_dq', 'ok': true}"#,
            "r19_xapi_dq",
            r#"'ok': true}"#,
        ),
        (
            "log: \"unclosed X-Api-Key: \", { r19_unclosed_brace\nHost: ok_r19_4\n",
            "r19_unclosed_brace",
            "Host: ok_r19_4",
        ),
        (
            "log: \"unclosed X-Api-Key: \", [ r19_unclosed_bracket\nHost: ok_r19_5\n",
            "r19_unclosed_bracket",
            "Host: ok_r19_5",
        ),
        (
            "log: \"unclosed X-Api-Key: \", 'r19_bs_nl_secret\\\n  r19_bs_nl_next'\nHost: ok_r19_6\n",
            "r19_bs_nl_secret",
            "Host: ok_r19_6",
        ),
        (
            "log: \"unclosed X-Api-Key: \", 'r19_bs_nl_secret\\\n  r19_bs_nl_next'\nHost: ok_r19_6\n",
            "r19_bs_nl_next",
            "Host: ok_r19_6",
        ),
        (
            "log: \"unclosed Authorization: Bearer part1\r\n  part2\"r19_folded_auth\nHost: ok_r19_7\n",
            "r19_folded_auth",
            "Host: ok_r19_7",
        ),
        (
            "log: \"unclosed Cookie: sid=a;\r\n  sid2=part2\"r19_folded_cookie\nHost: ok_r19_8\n",
            "r19_folded_cookie",
            "Host: ok_r19_8",
        ),
        (
            r#"["X-Api-Key: r19_arr_tok", {"ok": true}]"#,
            "r19_arr_tok",
            r#", {"ok": true}]"#,
        ),
    ];
    for (raw, secret, keep) in round19_header_cases {
        let out = redactor.redact_str(raw);
        let text = out.redacted_str().unwrap();
        assert!(
            !text.contains(secret),
            "Round 19 header case leaked `{secret}`: {text}"
        );
        assert!(
            text.contains(keep),
            "Round 19 header case over-redacted `{keep}`: {text}"
        );
    }

    // 40. Round 20: unquoted `X-Api-Key` / `X-Auth-Token` mid-value `obs-fold` continuations
    //     containing bare quotes or `}`, long (> 512-byte) / deeply nested (> 16-level) container
    //     siblings preserved without hard cap regressions, and O(n) DoS bound on adversarial
    //     repeated `, {` chains.
    let round20_folded_cases = [
        (
            "log: \"unclosed X-Api-Key: part1\r\n  part2\"r20_folded_xapi_dq\nHost: ok_r20_1\n",
            "r20_folded_xapi_dq",
            "Host: ok_r20_1",
        ),
        (
            "X-Api-Key: part1\r\n  part2}r20_folded_xapi_brace\nHost: ok_r20_2\n",
            "r20_folded_xapi_brace",
            "Host: ok_r20_2",
        ),
        (
            "X-Auth-Token: part1\r\n  part2'r20_folded_xauth_sq\nHost: ok_r20_3\n",
            "r20_folded_xauth_sq",
            "Host: ok_r20_3",
        ),
    ];
    for (raw, secret, keep) in round20_folded_cases {
        let out = redactor.redact_str(raw);
        let text = out.redacted_str().unwrap();
        assert!(
            !text.contains(secret),
            "Round 20 folded case leaked `{secret}`: {text}"
        );
        assert!(
            text.contains(keep),
            "Round 20 folded case over-redacted `{keep}`: {text}"
        );
    }

    let long_key = "k".repeat(700);
    let long_body = "x".repeat(700);
    let long_cookie_dict =
        format!("{{'h': 'Cookie: sid=r20_ck_1', '{long_key}': True, 'ok': True}}");
    let long_cookie_dict_out = redactor.redact_str(&long_cookie_dict);
    let long_cookie_dict_str = long_cookie_dict_out.redacted_str().unwrap();
    assert!(!long_cookie_dict_str.contains("r20_ck_1"));
    assert!(long_cookie_dict_str.contains(&format!("'{long_key}': True, 'ok': True}}")));

    let long_cookie_list = format!("['Cookie: sid=r20_ck_2', {{'body': '{long_body}'}}]");
    let long_cookie_list_out = redactor.redact_str(&long_cookie_list);
    let long_cookie_list_str = long_cookie_list_out.redacted_str().unwrap();
    assert!(!long_cookie_list_str.contains("r20_ck_2"));
    assert!(long_cookie_list_str.contains(&format!("{{'body': '{long_body}'}}]")));

    let long_fold_arr = format!(r#"["X-Api-Key: r20_fold_secret\n  ", {{"body": "{long_body}"}}]"#);
    let long_fold_arr_out = redactor.redact_str(&long_fold_arr);
    let long_fold_arr_str = long_fold_arr_out.redacted_str().unwrap();
    assert!(!long_fold_arr_str.contains("r20_fold_secret"));
    let parsed_lfa: serde_json::Value = serde_json::from_str(long_fold_arr_str)
        .expect("long sibling JSON array after trailing fold must remain valid JSON");
    assert_eq!(parsed_lfa[1]["body"], long_body);

    let deep_nested = format!(
        r#"["X-Api-Key: r20_deep_secret\n  ", {}1{}]"#,
        "[".repeat(20),
        "]".repeat(20)
    );
    let deep_nested_out = redactor.redact_str(&deep_nested);
    let deep_nested_str = deep_nested_out.redacted_str().unwrap();
    assert!(!deep_nested_str.contains("r20_deep_secret"));
    let _: serde_json::Value = serde_json::from_str(deep_nested_str)
        .expect("deeply nested sibling JSON array must remain valid JSON");

    let mut adversarial_nested = String::from("log: \"unclosed ");
    adversarial_nested.push_str(&"X-Api-Key: \", {".repeat(5_000));
    adversarial_nested.push_str(&"}".repeat(5_000));
    let adv_started = std::time::Instant::now();
    let _ = redactor.redact_str(&adversarial_nested);
    let adv_elapsed = adv_started.elapsed();
    assert!(
        adv_elapsed < std::time::Duration::from_secs(2),
        "adversarial nested container closer took {adv_elapsed:?} (expected O(n))"
    );

    // 41. Round 21: folded continuation lines starting with `}` / `,` (inside active quoted
    //     containers and raw `obs-fold`), and nested sibling containers each holding a `Cookie:`
    //     or folded `X-Api-Key:` header without budget exhaustion or over-redaction.
    let round21_folded_cases = [
        (
            r#"{"h": "X-Api-Key: part1\n  }leaked_r21_json", "ok": true}"#,
            "leaked_r21_json",
            r#""ok": true}"#,
        ),
        (
            "X-Api-Key: part1\r\n  }leaked_r21_brace\nHost: ok_r21_2\n",
            "leaked_r21_brace",
            "Host: ok_r21_2",
        ),
        (
            "X-Api-Key: part1\r\n  ,leaked_r21_comma\nHost: ok_r21_3\n",
            "leaked_r21_comma",
            "Host: ok_r21_3",
        ),
    ];
    for (raw, secret, keep) in round21_folded_cases {
        let out = redactor.redact_str(raw);
        let text = out.redacted_str().unwrap();
        assert!(
            !text.contains(secret),
            "Round 21 folded case leaked `{secret}`: {text}"
        );
        assert!(
            text.contains(keep),
            "Round 21 folded case over-redacted `{keep}`: {text}"
        );
    }

    let nested_cookie_arr = format!(
        "{}'ok_r21_nested'{}",
        "['Cookie: sid=r21_ck', ".repeat(10),
        "]".repeat(10)
    );
    let nested_cookie_out = redactor.redact_str(&nested_cookie_arr);
    let nested_cookie_str = nested_cookie_out.redacted_str().unwrap();
    assert!(!nested_cookie_str.contains("r21_ck"));
    assert!(nested_cookie_str.contains(&format!("'ok_r21_nested'{}", "]".repeat(10))));

    let nested_xapi_arr = r#"["X-Api-Key: r21_s1\n  ", ["X-Api-Key: r21_s2\n  ", ["X-Api-Key: r21_s3\n  ", "ok_r21"]]]"#;
    let nested_xapi_out = redactor.redact_str(nested_xapi_arr);
    let nested_xapi_str = nested_xapi_out.redacted_str().unwrap();
    for s in ["r21_s1", "r21_s2", "r21_s3"] {
        assert!(!nested_xapi_str.contains(s));
    }
    let parsed_nested: serde_json::Value = serde_json::from_str(nested_xapi_str)
        .expect("nested folded X-Api-Key JSON arrays must remain valid JSON");
    assert_eq!(parsed_nested[1][1][1], "ok_r21");

    // 42. Round 22: one large indexed line followed by many short indexed lines stays O(M + L),
    //     Python prefixed strings in sibling containers preserve following fields, malformed
    //     containers (`{\"...}` / `{x'y}`) cannot skip redaction, unquoted JSON-escaped folds
    //     starting with `}` are redacted, and pretty-printed `},` structural clusters are preserved.
    let mut big_then_short = String::from("['Cookie: sid=r22_big', ");
    big_then_short.push_str(&"[".repeat(5_000));
    big_then_short.push_str("'x'");
    big_then_short.push_str(&"]".repeat(5_000));
    big_then_short.push_str("]\n");
    for _ in 0..5_000 {
        big_then_short.push_str("['Cookie: sid=r22_short', 'ok']\n");
    }
    let big_short_started = std::time::Instant::now();
    let big_short_out = redactor.redact_str(&big_then_short);
    let big_short_elapsed = big_short_started.elapsed();
    assert!(
        big_short_elapsed < std::time::Duration::from_secs(2),
        "large line followed by 5,000 short indexed lines took {big_short_elapsed:?} (expected O(n))"
    );
    assert!(!big_short_out.redacted_str().unwrap().contains("r22_big"));
    assert!(!big_short_out.redacted_str().unwrap().contains("r22_short"));

    let round22_cases = [
        (
            r#"['Cookie: sid=secret_r22_py_b', {'body': b'{"truncated": 1', 'status': 200}]"#,
            "secret_r22_py_b",
            "'status': 200}]",
        ),
        (
            r#"['Cookie: sid=secret_r22_py_r', {'re': r'foo}bar', 'status': 201}]"#,
            "secret_r22_py_r",
            "'status': 201}]",
        ),
        (
            r#"['Cookie: sid=secret_r22_py_br', {'raw': br"a}b", 'status': 202}]"#,
            "secret_r22_py_br",
            "'status': 202}]",
        ),
        (
            "log: \"unclosed X-Api-Key: \", {\\\"secret_r22_bs}, leaked_r22_bs\nHost: ok_r22_4\n",
            "leaked_r22_bs",
            "Host: ok_r22_4",
        ),
        (
            "log: \"unclosed X-Api-Key: \", {x'y}, leaked_r22_mal_q\nHost: ok_r22_5\n",
            "leaked_r22_mal_q",
            "Host: ok_r22_5",
        ),
        (
            r#"msg=X-Api-Key: part1\n  }leaked_r22_esc_brace\nHost: ok_r22_6"#,
            "leaked_r22_esc_brace",
            r#"\nHost: ok_r22_6"#,
        ),
        (
            "Request {\n    headers: {\n        X-Api-Key: secret_r22_dbg\n    },\n    path: \"/health\",\n}\n",
            "secret_r22_dbg",
            "    },\n    path: \"/health\",\n}",
        ),
    ];
    for (raw, secret, keep) in round22_cases {
        let out = redactor.redact_str(raw);
        let text = out.redacted_str().unwrap();
        assert!(
            !text.contains(secret),
            "Round 22 case leaked `{secret}`: {text}"
        );
        assert!(
            text.contains(keep),
            "Round 22 case over-redacted `{keep}`: {text}"
        );
    }

    // 43. Round 23: raw & JSON-escaped `},` followed by folded secrets, `quote_at` sync with
    //     Python-prefixed strings, direct sibling Python-prefixed strings after `,`, and
    //     non-folded literal `\n` after an auth scheme (`Bearer\n}`).
    let round23_cases = [
        (
            "X-Api-Key: part1\r\n  },\r\n  leaked_r23_raw\r\nHost: ok_r23_1\n",
            "leaked_r23_raw",
            "Host: ok_r23_1",
        ),
        (
            r#"X-Api-Key: part1\n  },\n  leaked_r23_esc\nHost: ok_r23_2"#,
            "leaked_r23_esc",
            r#"\nHost: ok_r23_2"#,
        ),
        (
            "log: b'abc ' Cookie: sid=part1', 'leaked_r23_py_ck'\nHost: ok_r23_3\n",
            "leaked_r23_py_ck",
            "Host: ok_r23_3",
        ),
        (
            "log: b'abc ' Authorization: Bearer \"part1' } leaked_r23_py_auth\"\nHost: ok_r23_4\n",
            "leaked_r23_py_auth",
            "Host: ok_r23_4",
        ),
        (
            r#"["Cookie: sid=r23_s1", {'body': b"{'h': 'Cookie: sid=r23_s2', 'safe': 'ok'}", 'status': 200}]"#,
            "r23_s2",
            "'status': 200}]",
        ),
        (
            "{'body': b'Cookie: sid=r23_s3', 'status': 200}",
            "r23_s3",
            ", 'status': 200}",
        ),
        (
            r#"['Cookie: sid=r23_sib', b'{"truncated": 1', 'status': 200]"#,
            "r23_sib",
            r#", b'{"truncated": 1', 'status': 200]"#,
        ),
        (
            r#"msg={Authorization: Bearer\n} next=ok_r23_8"#,
            r#"\n[REDACTED]"#,
            r#"\n} next=ok_r23_8"#,
        ),
    ];
    for (raw, forbidden, keep) in round23_cases {
        let out = redactor.redact_str(raw);
        let text = out.redacted_str().unwrap();
        assert!(
            !text.contains(forbidden),
            "Round 23 case failed forbidden check `{forbidden}`: {text}"
        );
        assert!(
            text.contains(keep),
            "Round 23 case over-redacted `{keep}`: {text}"
        );
    }

    // 44. Round 24: full lone-closer & chained-closer validation, logical indentation across raw
    //     and JSON-escaped `\n`/`\t`, sibling container openers (`{status: 200}` / `{\n  status: 201}`),
    //     strict quoted-key newline guards, and non-folded `\n` rejection in `AUTH_SCHEME_IN_VALUE_RE`.
    let round24_cases = [
        (
            "    X-Api-Key: part1\r\n  },\r\n  }leaked_r24_brace\r\nHost: ok_r24_1\n",
            "leaked_r24_brace",
            "Host: ok_r24_1",
        ),
        (
            "    X-Api-Key: part1\r\n  },\r\n  },\r\n  leaked_r24_chained\r\nHost: ok_r24_2\n",
            "leaked_r24_chained",
            "Host: ok_r24_2",
        ),
        (
            "    X-Api-Key: part1\r\n  },\r\n  {\r\n  leaked_r24_open_brace\r\nHost: ok_r24_2b\n",
            "leaked_r24_open_brace",
            "Host: ok_r24_2b",
        ),
        (
            r#"    X-Api-Key: part1\n\t\t\t},\n  foo: leaked_r24_tab\nHost: ok_r24_3"#,
            "leaked_r24_tab",
            r#"\nHost: ok_r24_3"#,
        ),
        (
            r#"    prefix\nX-Api-Key: part1\n  },\n  foo: leaked_r24_esc_nl\nHost: ok_r24_4"#,
            "leaked_r24_esc_nl",
            r#"\nHost: ok_r24_4"#,
        ),
        (
            r#"Request {\n    headers: {\n        X-Api-Key: secret_r24_esc_dbg\n    },\n    path: "/health",\n}"#,
            "secret_r24_esc_dbg",
            r#"\n    },\n    path: "/health",\n}"#,
        ),
        (
            "[\n    {\n        X-Api-Key: secret_r24_arr1\n    },\n    {status: 200}\n]\n",
            "secret_r24_arr1",
            "    },\n    {status: 200}\n]",
        ),
        (
            "[\n    {\n        X-Api-Key: secret_r24_arr2\n    },\n    {\n        status: 201\n    }\n]\n",
            "secret_r24_arr2",
            "    },\n    {\n        status: 201\n    }\n]",
        ),
        (
            "    X-Api-Key: part1\r\n  },\r\n  \"leaked_r24_bs\\\nkey\": \"val\"\nHost: ok_r24_7\n",
            "leaked_r24_bs",
            "Host: ok_r24_7",
        ),
        (
            r#"    X-Api-Key: part1\n  },\n  "leaked_r24_escnl\n  key": "val"\nHost: ok_r24_8"#,
            "leaked_r24_escnl",
            r#"\nHost: ok_r24_8"#,
        ),
        (
            r#"Authorization: Bearer\nHost: ok_r24_next_header"#,
            r#"Authorization: Bearer\n[REDACTED]"#,
            r#"\nHost: ok_r24_next_header"#,
        ),
        (
            r#"msg=(Authorization: Bearer\n) next=ok_r24_paren"#,
            r#"Authorization: Bearer\n[REDACTED]"#,
            r#"\n) next=ok_r24_paren"#,
        ),
        (
            r#"msg={Authorization: Bearer\n  \n} next=ok_r24_fold_nl"#,
            r#"Authorization: Bearer\n  [REDACTED]"#,
            r#"\n} next=ok_r24_fold_nl"#,
        ),
        (
            "    X-Api-Key: part1\r\n  },\r\n  {}\r\n  leaked_r25_empty_obj\r\nHost: ok_r25_1\n",
            "leaked_r25_empty_obj",
            "Host: ok_r25_1",
        ),
        (
            "    X-Api-Key: part1\r\n  },\r\n  {\r\n  }\r\n  leaked_r25_ml_empty\r\nHost: ok_r25_2\n",
            "leaked_r25_ml_empty",
            "Host: ok_r25_2",
        ),
        (
            "    X-Api-Key: part1\r\n  },\r\n  {foo: leaked_r25_unclosed_inline\r\nHost: ok_r25_3\r\n",
            "leaked_r25_unclosed_inline",
            "Host: ok_r25_3",
        ),
        (
            "    X-Api-Key: part1\r\n  },\r\n  {status: 200}\r\n  leaked_r25_after_inline\r\nHost: ok_r25_4\n",
            "leaked_r25_after_inline",
            "Host: ok_r25_4",
        ),
        (
            r#"foo\\n    X-Api-Key: part1\n  },\n  foo: leaked_r25_bs_parity\nHost: ok_r25_5"#,
            "leaked_r25_bs_parity",
            r#"\nHost: ok_r25_5"#,
        ),
        (
            "    X-Api-Key: part1\r\n  },\r\n  {[leaked_r26_obj_arr]}\r\nHost: ok_r26_1\n",
            "leaked_r26_obj_arr",
            "Host: ok_r26_1",
        ),
        (
            "    X-Api-Key: part1\r\n  },\r\n  [[leaked_r26_arr_arr]]\r\nHost: ok_r26_2\n",
            "leaked_r26_arr_arr",
            "Host: ok_r26_2",
        ),
        (
            "    X-Api-Key: part1\r\n  },\r\n  [{} leaked_r26_trailing]\r\nHost: ok_r26_3\n",
            "leaked_r26_trailing",
            "Host: ok_r26_3",
        ),
        (
            "    X-Api-Key: part1\r\n  },\r\n  [\r\n    {}\r\n    leaked_r26_ml_inner\r\nHost: ok_r26_4\n",
            "leaked_r26_ml_inner",
            "Host: ok_r26_4",
        ),
        (
            "[\n    {\n        X-Api-Key: secret_r26_nested\n    },\n    [\n        {status: 200}\n    ]\n]\n",
            "secret_r26_nested",
            "    },\n    [\n        {status: 200}\n    ]\n]",
        ),
        (
            "    X-Api-Key: part1\r\n  },\r\n  {status: leaked_r27_brace{}\r\nHost: ok_r27_1\n",
            "leaked_r27_brace",
            "Host: ok_r27_1",
        ),
        (
            "    X-Api-Key: part1\r\n  },\r\n  {status: leaked_r27_bracket[}\r\nHost: ok_r27_2\n",
            "leaked_r27_bracket",
            "Host: ok_r27_2",
        ),
        (
            "    X-Api-Key: part1\r\n  },\r\n  {status: leaked_r27_paren(}\r\nHost: ok_r27_3\n",
            "leaked_r27_paren",
            "Host: ok_r27_3",
        ),
        (
            "    X-Api-Key: part1\r\n  },\r\n  [\r\n    tok:leaked_r27_arr_field\r\nHost: ok_r27_4\n",
            "leaked_r27_arr_field",
            "Host: ok_r27_4",
        ),
        (
            "    X-Api-Key: part1\r\n  },\r\n  (\r\n    tok:leaked_r27_tuple_field\r\nHost: ok_r27_5\n",
            "leaked_r27_tuple_field",
            "Host: ok_r27_5",
        ),
        (
            "    X-Api-Key: part1\r\n  },\r\n  [\r\n    {},\r\n    tok:leaked_r27_arr_after_obj\r\nHost: ok_r27_6\n",
            "leaked_r27_arr_after_obj",
            "Host: ok_r27_6",
        ),
        (
            "    X-Api-Key: part1\r\n  },\r\n  {\r\n    []\r\n    tok:leaked_r27_obj_bare_arr\r\nHost: ok_r27_7\n",
            "leaked_r27_obj_bare_arr",
            "Host: ok_r27_7",
        ),
    ];
    for (raw, forbidden, keep) in round24_cases {
        let out = redactor.redact_str(raw);
        let text = out.redacted_str().unwrap();
        assert!(
            !text.contains(forbidden),
            "Round 24 case failed forbidden check `{forbidden}`: {text}"
        );
        assert!(
            text.contains(keep),
            "Round 24 case over-redacted `{keep}`: {text}"
        );
    }
}

#[test]
fn redacts_host_pairing_and_bearer_tokens_json_keys_and_cli_commands() {
    let redactor = Redactor::new();

    // Real-length host pairing (`dpair_` + 48 hex) and host bearer (`dhost_` + 64 hex) tokens.
    let pairing_token = "dpair_0123456789abcdef0123456789abcdef0123456789abcdef";
    let host_token = "dhost_0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    // 1. JSON with host_token (dhost_...), pairing_token, worker_token, bearer_token.
    let json_payload = json!({
        "host_id": "host_1",
        "host_token": host_token,
        "pairing_token": pairing_token,
        "worker_token": "opaque_worker_secret_val",
        "bearer_token": "opaque_bearer_secret_val",
        "command": format!("dispatch-host link --server https://dispatch.example.org --token {pairing_token} --name 'Node A'"),
        "alt_command": format!("dispatch-host link --server https://dispatch.example.org --token={pairing_token}"),
    })
    .to_string();

    let json_out = redactor.redact_json_str(&json_payload);
    let json_text = json_out.redacted_str().unwrap();
    assert!(
        json_out
            .redacted_categories
            .contains(&RedactionCategory::DispatchToken)
    );
    assert!(
        json_out
            .redacted_categories
            .contains(&RedactionCategory::CloudCredential)
    );
    for secret in [
        pairing_token,
        host_token,
        "dpair_",
        "dhost_",
        "opaque_worker_secret_val",
        "opaque_bearer_secret_val",
    ] {
        assert!(
            !json_text.contains(secret),
            "redact_json_str leaked `{secret}`: {json_text}"
        );
    }
    assert!(
        json_text.contains(r#""host_id":"host_1""#),
        "non-secret host_id must be preserved: {json_text}"
    );
    assert!(
        json_text.contains(
            "dispatch-host link --server https://dispatch.example.org --token [REDACTED]"
        ),
        "CLI command structure should remain readable after token redaction: {json_text}"
    );

    // 2. Plain text `redact_str` covers the same JSON payload, non-prefixed keys, and CLI lines.
    let str_out = redactor.redact_str(&json_payload);
    let str_text = str_out.redacted_str().unwrap();
    assert!(
        str_out
            .redacted_categories
            .contains(&RedactionCategory::DispatchToken)
    );
    assert!(
        str_out
            .redacted_categories
            .contains(&RedactionCategory::CloudCredential)
    );
    for secret in [
        pairing_token,
        host_token,
        "dpair_",
        "dhost_",
        "opaque_worker_secret_val",
        "opaque_bearer_secret_val",
    ] {
        assert!(
            !str_text.contains(secret),
            "redact_str leaked `{secret}`: {str_text}"
        );
    }
    assert!(str_text.contains(r#""host_id":"host_1""#));

    // 3. Standalone CLI command and opaque host_token JSON key without known prefix.
    let cli_line = format!(
        "running: dispatch-host link --server https://dispatch.example.org --token {pairing_token} && auth={host_token}"
    );
    let cli_out = redactor.redact_str(&cli_line);
    let cli_text = cli_out.redacted_str().unwrap();
    assert!(!cli_text.contains("dpair_"));
    assert!(!cli_text.contains("dhost_"));
    assert_eq!(cli_out.redaction_count, 2);

    let opaque_json = r#"{"host_id":"host_1","host_token":"opaque_non_prefixed_host_secret","pairing_token":"opaque_non_prefixed_pairing_secret"}"#;
    let opaque_json_out = redactor.redact_json_str(opaque_json);
    let opaque_json_text = opaque_json_out.redacted_str().unwrap();
    assert!(!opaque_json_text.contains("opaque_non_prefixed_host_secret"));
    assert!(!opaque_json_text.contains("opaque_non_prefixed_pairing_secret"));
    assert!(opaque_json_text.contains(r#""host_id":"host_1""#));
    assert!(opaque_json_text.contains(r#""host_token":"[REDACTED]""#));
    assert!(opaque_json_text.contains(r#""pairing_token":"[REDACTED]""#));

    // 4. Boundary contexts where Dispatch tokens immediately follow alphanumeric/underscore chars:
    //    ANSI color codes, percent-encoding, unicode escapes, and underscore-joined identifiers.
    let session_token = "dsp_sess_boundarySessionSecret0123456789";
    let worker_token = "dsp_wrk_boundaryWorkerSecret0123456789";
    let boundary_cases = [
        (
            "ansi_color",
            format!(
                "\x1b[32m{pairing_token}\x1b[0m \x1b[31m{host_token}\x1b[0m \x1b[33m{session_token}\x1b[0m"
            ),
        ),
        (
            "percent_encoded",
            format!(
                "https://dispatch.example.org/link?token%3D{pairing_token}%26auth%3D{host_token}%26w%3D{worker_token}"
            ),
        ),
        (
            "unicode_escape",
            format!(r"\u003d{pairing_token} \u003d{host_token} \u003d{session_token}"),
        ),
        (
            "underscore_prefix",
            format!("tok_{host_token} pair_{pairing_token} wrk_{worker_token}"),
        ),
    ];
    for (label, raw_case) in &boundary_cases {
        let out = redactor.redact_str(raw_case);
        let text = out.redacted_str().unwrap();
        assert!(
            out.redacted_categories
                .contains(&RedactionCategory::DispatchToken),
            "case `{label}` missing DispatchToken category: {text}"
        );
        for leaked in [
            pairing_token,
            host_token,
            session_token,
            worker_token,
            "dpair_",
            "dhost_",
            "dsp_sess_",
            "dsp_wrk_",
        ] {
            assert!(
                !text.contains(leaked),
                "case `{label}` leaked `{leaked}`: {text}"
            );
        }
    }

    let boundary_json = json!({
        "ansi": format!("\x1b[32m{pairing_token}\x1b[0m"),
        "percent": format!("token%3D{pairing_token}"),
        "unicode": format!(r"\u003d{host_token}"),
        "underscore": format!("tok_{host_token}"),
    })
    .to_string();
    let boundary_json_out = redactor.redact_json_str(&boundary_json);
    let boundary_json_text = boundary_json_out.redacted_str().unwrap();
    for leaked in [pairing_token, host_token, "dpair_", "dhost_"] {
        assert!(
            !boundary_json_text.contains(leaked),
            "redact_json_str boundary case leaked `{leaked}`: {boundary_json_text}"
        );
    }

    // 5. Re-redaction must be idempotent.
    let second_pass = redactor.redact_json_str(json_text);
    assert_eq!(second_pass.redaction_count, 0);
}
