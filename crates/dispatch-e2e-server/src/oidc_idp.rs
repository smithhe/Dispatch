//! Real loopback OIDC Identity Provider for deterministic E2E authentication flows.
//!
//! Serves `/.well-known/openid-configuration`, `/jwks`, `/authorize`, and `/token` on an ephemeral
//! `127.0.0.1:0` listener using a freshly generated ephemeral Ed25519 asymmetric signing key
//! (lifted from `dispatch-server`'s OIDC integration tests). Every authorization code is
//! single-use, bound to `client_id`, `redirect_uri`, `nonce`, and PKCE S256 `code_challenge`.

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::{Query, State};
use axum::http::header::{CACHE_CONTROL, LOCATION, PRAGMA};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Form, Json, Router};
use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use chrono::{Duration as ChronoDuration, Utc};
use openidconnect::core::{
    CoreEdDsaPrivateSigningKey, CoreIdToken, CoreIdTokenClaims, CoreJsonWebKeySet,
    CoreJwsSigningAlgorithm,
};
use openidconnect::{
    Audience, EmptyAdditionalClaims, EndUserEmail, EndUserName, IssuerUrl, JsonWebKeyId,
    LocalizedClaim, Nonce, PrivateSigningKey as _, StandardClaims, SubjectIdentifier,
};
use rand::TryRngCore as _;
use rand::rngs::OsRng;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use tokio::net::TcpListener;
use tokio::sync::{Mutex, watch};
use url::Url;

pub const DEFAULT_OIDC_SUBJECT: &str = "owner-sub-001";

/// Generates a fresh ephemeral Ed25519 signing key in PKCS#8 PEM format (no hardcoded key material).
fn generate_ephemeral_ed25519_key(kid: &str) -> CoreEdDsaPrivateSigningKey {
    const PKCS8_ED25519_PREFIX: [u8; 16] = [
        0x30, 0x2e, 0x02, 0x01, 0x00, 0x30, 0x05, 0x06, 0x03, 0x2b, 0x65, 0x70, 0x04, 0x22, 0x04,
        0x20,
    ];
    let mut seed = [0u8; 32];
    OsRng.try_fill_bytes(&mut seed).expect("os rng");
    let mut der = Vec::with_capacity(48);
    der.extend_from_slice(&PKCS8_ED25519_PREFIX);
    der.extend_from_slice(&seed);
    let pem = format!(
        "-----BEGIN PRIVATE KEY-----\n{}\n-----END PRIVATE KEY-----\n",
        STANDARD.encode(&der)
    );
    CoreEdDsaPrivateSigningKey::from_ed25519_pem(&pem, Some(JsonWebKeyId::new(kid.to_string())))
        .expect("valid ephemeral Ed25519 signing key")
}

fn random_auth_code() -> String {
    let mut bytes = [0u8; 24];
    OsRng.try_fill_bytes(&mut bytes).expect("os rng");
    format!("e2e_code_{}", URL_SAFE_NO_PAD.encode(bytes))
}

#[derive(Clone)]
struct IssuedAuthCode {
    client_id: String,
    redirect_uri: String,
    code_challenge: String,
    nonce: String,
}

struct LoopbackOidcInner {
    issuer: String,
    expected_client_id: String,
    signing_key: CoreEdDsaPrivateSigningKey,
    subject: String,
    codes: HashMap<String, IssuedAuthCode>,
}

/// Running loopback OIDC IdP handle with runtime subject toggling for auth tests.
#[derive(Clone)]
pub struct LoopbackOidcIdp {
    issuer: String,
    inner: Arc<Mutex<LoopbackOidcInner>>,
}

impl LoopbackOidcIdp {
    pub async fn start(
        expected_client_id: impl Into<String>,
        initial_subject: impl Into<String>,
        mut shutdown_rx: watch::Receiver<bool>,
    ) -> anyhow::Result<(Self, tokio::task::JoinHandle<()>)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let issuer = format!("http://{addr}");

        let inner = Arc::new(Mutex::new(LoopbackOidcInner {
            issuer: issuer.clone(),
            expected_client_id: expected_client_id.into(),
            signing_key: generate_ephemeral_ed25519_key("e2e-ed25519-1"),
            subject: initial_subject.into(),
            codes: HashMap::new(),
        }));

        let router = Router::new()
            .route("/.well-known/openid-configuration", get(discovery_handler))
            .route("/jwks", get(jwks_handler))
            .route("/authorize", get(authorize_handler))
            .route("/token", post(token_handler))
            .with_state(Arc::clone(&inner));

        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, router)
                .with_graceful_shutdown(async move {
                    while !*shutdown_rx.borrow() {
                        if shutdown_rx.changed().await.is_err() {
                            break;
                        }
                    }
                })
                .await;
        });

        Ok((Self { issuer, inner }, handle))
    }

    pub fn issuer(&self) -> &str {
        &self.issuer
    }

    pub async fn set_subject(&self, subject: String) {
        self.inner.lock().await.subject = subject;
    }

    pub async fn subject(&self) -> String {
        self.inner.lock().await.subject.clone()
    }

    pub async fn reset(&self, default_subject: &str) {
        let mut guard = self.inner.lock().await;
        guard.subject = default_subject.to_string();
        guard.codes.clear();
    }
}

async fn discovery_handler(State(inner): State<Arc<Mutex<LoopbackOidcInner>>>) -> Json<Value> {
    let issuer = inner.lock().await.issuer.clone();
    Json(json!({
        "issuer": issuer,
        "authorization_endpoint": format!("{issuer}/authorize"),
        "token_endpoint": format!("{issuer}/token"),
        "jwks_uri": format!("{issuer}/jwks"),
        "response_types_supported": ["code"],
        "subject_types_supported": ["public"],
        "id_token_signing_alg_values_supported": ["EdDSA", "RS256"],
        "code_challenge_methods_supported": ["S256"]
    }))
}

async fn jwks_handler(
    State(inner): State<Arc<Mutex<LoopbackOidcInner>>>,
) -> Json<CoreJsonWebKeySet> {
    let guard = inner.lock().await;
    let jwk = guard.signing_key.as_verification_key();
    Json(CoreJsonWebKeySet::new(vec![jwk]))
}

#[derive(Deserialize)]
struct AuthorizeQuery {
    response_type: Option<String>,
    client_id: Option<String>,
    redirect_uri: Option<String>,
    state: Option<String>,
    nonce: Option<String>,
    code_challenge: Option<String>,
    code_challenge_method: Option<String>,
}

async fn authorize_handler(
    State(inner): State<Arc<Mutex<LoopbackOidcInner>>>,
    Query(q): Query<AuthorizeQuery>,
) -> Response {
    let bad = |msg: &'static str| {
        (
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "invalid_request", "error_description": msg })),
        )
            .into_response()
    };

    if q.response_type.as_deref() != Some("code") {
        return bad("response_type must be code");
    }
    if q.code_challenge_method.as_deref() != Some("S256") {
        return bad("code_challenge_method must be S256");
    }
    let Some(client_id) = q.client_id.filter(|s| !s.trim().is_empty()) else {
        return bad("missing client_id");
    };
    let Some(redirect_uri) = q.redirect_uri.filter(|s| !s.trim().is_empty()) else {
        return bad("missing redirect_uri");
    };
    let Some(state) = q.state.filter(|s| !s.trim().is_empty()) else {
        return bad("missing state");
    };
    let Some(nonce) = q.nonce.filter(|s| !s.trim().is_empty()) else {
        return bad("missing nonce");
    };
    let Some(code_challenge) = q.code_challenge.filter(|s| !s.trim().is_empty()) else {
        return bad("missing code_challenge");
    };

    let Ok(mut target_url) = Url::parse(&redirect_uri) else {
        return bad("invalid redirect_uri");
    };

    let code = random_auth_code();
    {
        let mut guard = inner.lock().await;
        if client_id != guard.expected_client_id {
            return bad("unknown client_id");
        }
        guard.codes.insert(
            code.clone(),
            IssuedAuthCode {
                client_id,
                redirect_uri,
                code_challenge,
                nonce,
            },
        );
    }

    target_url
        .query_pairs_mut()
        .append_pair("code", &code)
        .append_pair("state", &state);

    let Ok(location) = HeaderValue::from_str(target_url.as_str()) else {
        return (
            StatusCode::INTERNAL_SERVER_ERROR,
            "invalid redirect location",
        )
            .into_response();
    };
    let mut resp = StatusCode::FOUND.into_response();
    let headers = resp.headers_mut();
    headers.insert(LOCATION, location);
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(PRAGMA, HeaderValue::from_static("no-cache"));
    resp
}

#[derive(Deserialize)]
struct TokenForm {
    grant_type: String,
    code: String,
    redirect_uri: String,
    client_id: Option<String>,
    code_verifier: Option<String>,
}

async fn token_handler(
    State(inner): State<Arc<Mutex<LoopbackOidcInner>>>,
    Form(form): Form<TokenForm>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    if form.grant_type != "authorization_code" {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "unsupported_grant_type" })),
        ));
    }

    let mut guard = inner.lock().await;
    let Some(issued) = guard.codes.remove(&form.code) else {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "invalid_grant" })),
        ));
    };

    if form.redirect_uri != issued.redirect_uri {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "invalid_grant" })),
        ));
    }
    if let Some(ref client_id) = form.client_id
        && client_id != &issued.client_id
    {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "invalid_client" })),
        ));
    }

    let Some(verifier) = form.code_verifier.as_deref() else {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "invalid_grant" })),
        ));
    };
    let computed_challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
    if computed_challenge != issued.code_challenge {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({ "error": "invalid_grant" })),
        ));
    }

    let now = Utc::now();
    let mut std_claims = StandardClaims::new(SubjectIdentifier::new(guard.subject.clone()))
        .set_email(Some(EndUserEmail::new("owner@example.org".to_string())));
    let mut localized_name = LocalizedClaim::new();
    localized_name.insert(None, EndUserName::new("Workspace Owner".to_string()));
    std_claims = std_claims.set_name(Some(localized_name));

    let claims = CoreIdTokenClaims::new(
        IssuerUrl::new(guard.issuer.clone()).expect("valid loopback issuer url"),
        vec![Audience::new(issued.client_id)],
        now + ChronoDuration::minutes(10),
        now,
        std_claims,
        EmptyAdditionalClaims {},
    )
    .set_nonce(Some(Nonce::new(issued.nonce)));

    let signed = CoreIdToken::new(
        claims,
        &guard.signing_key,
        CoreJwsSigningAlgorithm::EdDsa,
        None,
        None,
    )
    .map_err(|_| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(json!({ "error": "server_error" })),
        )
    })?;

    Ok(Json(json!({
        "access_token": "e2e_idp_access_token",
        "token_type": "Bearer",
        "expires_in": 600,
        "id_token": signed.to_string()
    })))
}
