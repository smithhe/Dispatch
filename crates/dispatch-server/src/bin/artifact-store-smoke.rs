//! Opt-in live Backblaze B2 (S3-compatible) smoke-verification CLI.
//!
//! Reads `OBJECT_STORE_*` from the environment (failing closed unless `OBJECT_STORE_BACKEND=s3`
//! or `b2` and all required credentials/endpoint/region/bucket settings are valid), uploads one
//! synthetic evidence artifact and one synthetic verbose log artifact containing fake secret
//! patterns under a clean smoke prefix, downloads both back, asserts every synthetic secret was
//! redacted and SHA-256 matches, deletes both objects (even on failure), and prints a clean
//! redacted JSON summary.
//!
//! Usage:
//!
//! ```text
//! cargo run -p dispatch-server --bin artifact-store-smoke [-- --prefix <custom-prefix>]
//! ```

use anyhow::{Context, bail};
use chrono::Utc;
use dispatch_core::{ObjectStoreBackend, ObjectStoreConfig, OrgId, ProjectId};
use dispatch_server::auth::crypto::generate_public_id;
use dispatch_server::linear_subscriptions::build_safe_env_filter;
use dispatch_server::storage::{
    ArtifactKind, ArtifactPayload, ArtifactRetentionClass, ArtifactScope, ArtifactStore,
    PutArtifactRequest, REDACTED_PLACEHOLDER, RedactionCategory,
};
use serde::Serialize;
use serde_json::json;

struct CliArgs {
    prefix_override: Option<String>,
}

impl CliArgs {
    fn parse() -> anyhow::Result<Self> {
        Self::parse_from(std::env::args().skip(1))
    }

    fn parse_from<I, S>(iter: I) -> anyhow::Result<Self>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut args = iter.into_iter().map(Into::into);
        let mut prefix_override = None;

        while let Some(arg) = args.next() {
            match arg.as_str() {
                "--prefix" => {
                    let value = args.next().context("--prefix requires a value")?;
                    prefix_override = Some(value);
                }
                "-h" | "--help" => {
                    println!(
                        "artifact-store-smoke [--prefix <prefix>]\n\
                         \n\
                         Reads OBJECT_STORE_* from environment (requires OBJECT_STORE_BACKEND=s3|b2).\n\
                         Uploads synthetic redacted evidence + verbose log artifacts, verifies readback\n\
                         redaction and SHA-256 integrity, deletes both smoke objects, and prints a\n\
                         redacted JSON summary."
                    );
                    std::process::exit(0);
                }
                other => bail!("unrecognized argument: {other}"),
            }
        }

        Ok(Self { prefix_override })
    }
}

#[derive(Debug, Serialize)]
struct ArtifactCheckSummary {
    object_key: String,
    retention_class: ArtifactRetentionClass,
    size_bytes: u64,
    sha256: String,
    redaction_count: usize,
    redacted_categories: Vec<RedactionCategory>,
    expires_at: Option<chrono::DateTime<Utc>>,
    head_size_matches: bool,
    sha256_verified: bool,
    redaction_marker_present: bool,
    all_synthetic_secrets_absent: bool,
}

#[derive(Debug, Serialize)]
struct CleanupSummary {
    deleted_keys: Vec<String>,
    all_deleted: bool,
    cleanup_errors: Vec<String>,
}

#[derive(Debug, Serialize)]
struct SmokeReport {
    checked_at: chrono::DateTime<Utc>,
    backend: ObjectStoreBackend,
    endpoint: String,
    region: String,
    bucket: String,
    prefix: String,
    log_retention_days: u32,
    evidence: Option<ArtifactCheckSummary>,
    verbose_log: Option<ArtifactCheckSummary>,
    cleanup: CleanupSummary,
    passed: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    error: Option<String>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    dotenvy::dotenv().ok();

    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_env_filter(build_safe_env_filter(
            std::env::var("RUST_LOG").ok().as_deref(),
            "info,dispatch_server=info,object_store=warn",
        ))
        .init();

    let cli = CliArgs::parse()?;
    let mut config = ObjectStoreConfig::from_env()
        .context("failed to load OBJECT_STORE_* configuration from environment")?;

    if config.backend != ObjectStoreBackend::S3 {
        bail!(
            "artifact-store-smoke requires OBJECT_STORE_BACKEND=s3 (or b2), got {:?}",
            config.backend
        );
    }

    let smoke_prefix = match cli.prefix_override {
        Some(explicit) => explicit,
        None => format!("{}/smoke", config.normalized_prefix()?),
    };
    config.prefix = smoke_prefix;
    config
        .validate()
        .context("invalid smoke object-store configuration")?;

    let endpoint = config
        .endpoint
        .clone()
        .context("OBJECT_STORE_ENDPOINT missing")?;
    let region = config
        .region
        .clone()
        .context("OBJECT_STORE_REGION missing")?;
    let bucket = config
        .bucket
        .clone()
        .context("OBJECT_STORE_BUCKET missing")?;
    let normalized_prefix = config.normalized_prefix()?;

    let store =
        ArtifactStore::from_config(&config).context("failed to initialize S3/B2 ArtifactStore")?;

    let run_id = generate_public_id("smoke_", 8).context("failed to generate smoke run ID")?;
    let scope = ArtifactScope::for_project(
        OrgId::new("org_smoke").expect("valid smoke org id"),
        ProjectId::new("proj_smoke").expect("valid smoke project id"),
    );

    // Clearly synthetic fake secret strings unique to this run (never printed).
    let fake_bearer = format!("synthetic_bearer_{run_id}");
    let fake_tab_bearer = format!("synthetic_tab_bearer_{run_id}");
    let fake_lin_oauth = format!("lin_oauth_synthetic_{run_id}.seg2.seg3");
    let fake_dsp_wrk = format!("dsp_wrk_synthetic_{run_id}");
    let fake_dsp_sess = format!("dsp_sess_synthetic_{run_id}");
    let fake_ghp = format!("ghp_syntheticTokenValue{run_id}");
    let fake_db_pass = format!("smoke_pass_{run_id}");
    let fake_query_token = format!("synthetic_access_tok_{run_id}");
    let fake_amz_sig = format!("synthetic_amz_sig_{run_id}");
    let fake_jwt = format!("eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJzbW9rZSJ9.sig_{run_id}");

    let mut forbidden_substrings = vec![
        fake_bearer.clone(),
        fake_tab_bearer.clone(),
        fake_lin_oauth.clone(),
        "seg2.seg3".to_string(),
        fake_dsp_wrk.clone(),
        fake_dsp_sess.clone(),
        fake_ghp.clone(),
        fake_db_pass.clone(),
        fake_query_token.clone(),
        fake_amz_sig.clone(),
        fake_jwt.clone(),
    ];
    if let Some(ak) = config.access_key_id.as_deref() {
        forbidden_substrings.push(ak.to_string());
    }
    if let Some(sk) = config.secret_access_key.as_deref() {
        forbidden_substrings.push(sk.to_string());
    }

    let evidence_json = serde_json::to_string_pretty(&json!({
        "smoke_run": run_id,
        "kind": "evidence_smoke",
        "headers": {
            "Authorization": format!("Bearer {fake_bearer}"),
            "X-Linear": fake_lin_oauth,
            "X-Worker": fake_dsp_wrk,
        },
        "database_url": format!("postgres://smoke_user:{fake_db_pass}@db.example.invalid:5432/dispatch"),
        "github_token": fake_ghp,
    }))?;

    let verbose_log_text = format!(
        "2026-01-01T00:00:00Z INFO smoke_run={run_id} starting tool execution\n\
         Authorization:\tBearer\t{fake_tab_bearer}\n\
         Cookie: dispatch_session={fake_dsp_sess}; theme=dark\n\
         GET https://api.example.invalid/callback?access_token={fake_query_token}&X-Amz-Signature={fake_amz_sig}\n\
         jwt={fake_jwt}\n\
         2026-01-01T00:00:01Z INFO finished tool execution\n"
    );

    let mut uploaded_keys: Vec<String> = Vec::new();
    let mut evidence_summary: Option<ArtifactCheckSummary> = None;
    let mut log_summary: Option<ArtifactCheckSummary> = None;

    let check_result: anyhow::Result<()> = async {
        // 1. Evidence artifact (indefinite retention under `<prefix>/evidence/...`).
        let stored_evidence = store
            .put_artifact(
                PutArtifactRequest::new(
                    scope.clone(),
                    ArtifactKind::FinalEvidence,
                    "smoke-evidence.json",
                    ArtifactPayload::json(evidence_json),
                )
                .with_artifact_id(format!("art_ev_{run_id}"))
                .with_metadata(json!({ "smoke_run": run_id })),
            )
            .await
            .context("failed to upload synthetic evidence artifact")?;
        uploaded_keys.push(stored_evidence.object_key.clone());

        if stored_evidence.retention_class != ArtifactRetentionClass::IndefiniteEvidence
            || stored_evidence.expires_at.is_some()
            || !stored_evidence.object_key.contains("/evidence/")
        {
            bail!("evidence artifact did not preserve indefinite evidence prefix/retention");
        }

        let ev_head = store
            .head_artifact(&stored_evidence.object_key)
            .await
            .context("HEAD failed for evidence artifact")?
            .context("uploaded evidence artifact missing from HEAD")?;
        let ev_retrieved = store
            .get_artifact(&stored_evidence.object_key, Some(&stored_evidence.sha256))
            .await
            .context("GET / SHA-256 verification failed for evidence artifact")?;
        let ev_body = ev_retrieved
            .as_utf8()
            .context("downloaded evidence artifact is not valid UTF-8")?;

        let ev_secrets_absent = forbidden_substrings
            .iter()
            .all(|secret| !ev_body.contains(secret));
        let ev_marker = ev_body.contains(REDACTED_PLACEHOLDER);

        evidence_summary = Some(ArtifactCheckSummary {
            object_key: stored_evidence.object_key.clone(),
            retention_class: stored_evidence.retention_class,
            size_bytes: stored_evidence.size_bytes,
            sha256: stored_evidence.sha256.to_string(),
            redaction_count: stored_evidence.redaction_count,
            redacted_categories: stored_evidence.redacted_categories.clone(),
            expires_at: stored_evidence.expires_at,
            head_size_matches: ev_head.size_bytes == stored_evidence.size_bytes,
            sha256_verified: ev_retrieved.sha256 == stored_evidence.sha256,
            redaction_marker_present: ev_marker,
            all_synthetic_secrets_absent: ev_secrets_absent,
        });

        if !ev_secrets_absent || !ev_marker || stored_evidence.redaction_count == 0 {
            bail!("evidence artifact redaction verification failed");
        }
        if ev_head.size_bytes != stored_evidence.size_bytes {
            bail!("evidence artifact HEAD size mismatch");
        }

        // 2. Verbose tool log artifact (lifecycle-governed retention under `<prefix>/logs/...`).
        let stored_log = store
            .put_artifact(
                PutArtifactRequest::new(
                    scope.clone(),
                    ArtifactKind::VerboseToolLog,
                    "smoke-tool.log",
                    ArtifactPayload::plain_text(verbose_log_text),
                )
                .with_artifact_id(format!("art_log_{run_id}"))
                .with_metadata(json!({ "smoke_run": run_id })),
            )
            .await
            .context("failed to upload synthetic verbose log artifact")?;
        uploaded_keys.push(stored_log.object_key.clone());

        if stored_log.retention_class != ArtifactRetentionClass::VerboseLog
            || stored_log.expires_at.is_none()
            || !stored_log.object_key.contains("/logs/")
        {
            bail!("verbose log artifact did not enforce logs prefix and expiration timestamp");
        }

        let log_head = store
            .head_artifact(&stored_log.object_key)
            .await
            .context("HEAD failed for verbose log artifact")?
            .context("uploaded verbose log artifact missing from HEAD")?;
        let log_retrieved = store
            .get_artifact(&stored_log.object_key, Some(&stored_log.sha256))
            .await
            .context("GET / SHA-256 verification failed for verbose log artifact")?;
        let log_body = log_retrieved
            .as_utf8()
            .context("downloaded verbose log artifact is not valid UTF-8")?;

        let log_secrets_absent = forbidden_substrings
            .iter()
            .all(|secret| !log_body.contains(secret));
        let log_marker = log_body.contains(REDACTED_PLACEHOLDER);

        log_summary = Some(ArtifactCheckSummary {
            object_key: stored_log.object_key.clone(),
            retention_class: stored_log.retention_class,
            size_bytes: stored_log.size_bytes,
            sha256: stored_log.sha256.to_string(),
            redaction_count: stored_log.redaction_count,
            redacted_categories: stored_log.redacted_categories.clone(),
            expires_at: stored_log.expires_at,
            head_size_matches: log_head.size_bytes == stored_log.size_bytes,
            sha256_verified: log_retrieved.sha256 == stored_log.sha256,
            redaction_marker_present: log_marker,
            all_synthetic_secrets_absent: log_secrets_absent,
        });

        if !log_secrets_absent || !log_marker || stored_log.redaction_count == 0 {
            bail!("verbose log artifact redaction verification failed");
        }
        if log_head.size_bytes != stored_log.size_bytes {
            bail!("verbose log artifact HEAD size mismatch");
        }

        Ok(())
    }
    .await;

    // Always attempt cleanup of every uploaded smoke object, even if assertions failed above.
    let mut deleted_keys = Vec::new();
    let mut cleanup_errors = Vec::new();
    for key in &uploaded_keys {
        match store.delete_artifact(key).await {
            Ok(()) => match store.exists(key).await {
                Ok(false) => deleted_keys.push(key.clone()),
                Ok(true) => cleanup_errors.push(format!("{key}: still exists after delete")),
                Err(err) => cleanup_errors.push(format!("{key}: post-delete check failed: {err}")),
            },
            Err(err) => cleanup_errors.push(format!("{key}: delete failed: {err}")),
        }
    }

    let all_deleted = cleanup_errors.is_empty() && deleted_keys.len() == uploaded_keys.len();
    let passed = check_result.is_ok() && all_deleted;
    let error = match (&check_result, all_deleted) {
        (Err(err), _) => Some(format!("{err:#}")),
        (Ok(()), false) => Some("one or more smoke objects failed cleanup".to_string()),
        (Ok(()), true) => None,
    };

    let report = SmokeReport {
        checked_at: Utc::now(),
        backend: config.backend,
        endpoint,
        region,
        bucket,
        prefix: normalized_prefix,
        log_retention_days: config.log_retention_days,
        evidence: evidence_summary,
        verbose_log: log_summary,
        cleanup: CleanupSummary {
            deleted_keys,
            all_deleted,
            cleanup_errors,
        },
        passed,
        error: error.clone(),
    };

    println!("{}", serde_json::to_string_pretty(&report)?);

    if !passed {
        bail!(
            "{}",
            error.unwrap_or_else(|| "artifact-store-smoke failed".to_string())
        );
    }

    Ok(())
}
