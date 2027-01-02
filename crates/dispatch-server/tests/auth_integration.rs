//! 100% offline integration tests for OIDC + PKCE owner auth (web + Tauri/Android desktop),
//! CSRF protection, secure-cookie policy, and revocable worker bearer-token auth.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use axum::body::{Body, to_bytes};
use axum::extract::State;
use axum::http::{Method, Request, StatusCode, header};
use axum::routing::{get, post};
use axum::{Form, Json, Router};
use base64::Engine as _;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use cookie::Cookie;
use dispatch_core::{AgentId, OrgId, ServerConfig};
use dispatch_server::auth::{
    AuthPolicy, AuthService, CSRF_COOKIE_NAME, CSRF_HEADER_NAME, Clock, CookieSecurityPolicy,
    InMemorySessionStore, InMemoryWorkerTokenStore, OIDC_TX_COOKIE_NAME, SESSION_COOKIE_NAME,
};
use dispatch_server::{AppState, build_router};
use openidconnect::core::{
    CoreEdDsaPrivateSigningKey, CoreIdToken, CoreIdTokenClaims, CoreJsonWebKeySet,
    CoreJwsSigningAlgorithm,
};
use openidconnect::{
    Audience, ClientId, EmptyAdditionalClaims, EndUserEmail, IssuerUrl, JsonWebKeyId,
    LocalizedClaim, Nonce, PrivateSigningKey as _, StandardClaims, SubjectIdentifier,
};
use rand::TryRngCore as _;
use rand::rngs::OsRng;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use tokio::net::TcpListener;
use tokio::sync::Mutex;
use tower::ServiceExt as _;
use url::Url;

/// Deterministic test clock whose current timestamp can be advanced cleanly without sleeping.
#[derive(Clone)]
struct TestClock {
    epoch_secs: Arc<AtomicI64>,
}

impl TestClock {
    fn new(initial: DateTime<Utc>) -> Self {
        Self {
            epoch_secs: Arc::new(AtomicI64::new(initial.timestamp())),
        }
    }

    fn now(&self) -> DateTime<Utc> {
        DateTime::from_timestamp(self.epoch_secs.load(Ordering::SeqCst), 0)
            .expect("valid test timestamp")
    }

    fn advance_secs(&self, delta: i64) {
        self.epoch_secs.fetch_add(delta, Ordering::SeqCst);
    }

    fn as_clock(&self) -> Clock {
        let clock = self.clone();
        Arc::new(move || clock.now())
    }
}

/// Generates a fresh ephemeral Ed25519 signing key in PKCS#8 PEM format (no hardcoded keys).
fn generate_ephemeral_ed25519_key(kid: &str) -> CoreEdDsaPrivateSigningKey {
    // RFC 8410 PKCS#8 v1 DER prefix for an Ed25519 32-byte private key seed.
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

#[derive(Clone)]
enum MockIdTokenMode {
    Valid,
    WrongSubject(String),
    WrongNonce(String),
    WrongAudience(String),
    WrongAzp(String),
    WrongIssuer(String),
    Expired,
    FutureIssuedAt,
    TamperedPayload,
    AlgNone,
    Hs256,
    MissingIdToken,
}

#[derive(Clone)]
struct IssuedAuthCode {
    client_id: String,
    redirect_uri: String,
    code_challenge: String,
    nonce: String,
}

struct MockOidcInner {
    issuer: String,
    signing_key: CoreEdDsaPrivateSigningKey,
    codes: HashMap<String, IssuedAuthCode>,
    mode: MockIdTokenMode,
    clock: TestClock,
}

#[derive(Clone)]
struct MockOidcProvider {
    issuer: String,
    inner: Arc<Mutex<MockOidcInner>>,
    _server_handle: Arc<tokio::task::JoinHandle<()>>,
}

impl MockOidcProvider {
    async fn start(clock: TestClock) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock OIDC listener");
        let addr = listener.local_addr().expect("mock OIDC local addr");
        let issuer = format!("http://{addr}");

        let inner = Arc::new(Mutex::new(MockOidcInner {
            issuer: issuer.clone(),
            signing_key: generate_ephemeral_ed25519_key("test-key-1"),
            codes: HashMap::new(),
            mode: MockIdTokenMode::Valid,
            clock,
        }));

        let app = Router::new()
            .route(
                "/.well-known/openid-configuration",
                get(mock_oidc_discovery),
            )
            .route("/jwks", get(mock_oidc_jwks))
            .route("/token", post(mock_oidc_token))
            .with_state(Arc::clone(&inner));

        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        Self {
            issuer,
            inner,
            _server_handle: Arc::new(handle),
        }
    }

    async fn set_mode(&self, mode: MockIdTokenMode) {
        self.inner.lock().await.mode = mode;
    }

    async fn rotate_signing_key(&self, new_kid: &str) {
        self.inner.lock().await.signing_key = generate_ephemeral_ed25519_key(new_kid);
    }

    /// Simulates the user approving an authorization request URL at the IdP and returns
    /// an authorization `code` bound to the request's `code_challenge`, `nonce`, and `redirect_uri`.
    async fn authorize_from_url(&self, auth_url: &Url) -> (String, String) {
        let params: HashMap<String, String> = auth_url
            .query_pairs()
            .map(|(k, v)| (k.into_owned(), v.into_owned()))
            .collect();

        assert_eq!(
            params.get("response_type").map(String::as_str),
            Some("code")
        );
        assert_eq!(
            params.get("code_challenge_method").map(String::as_str),
            Some("S256")
        );
        let client_id = params.get("client_id").expect("client_id").clone();
        let redirect_uri = params.get("redirect_uri").expect("redirect_uri").clone();
        let code_challenge = params
            .get("code_challenge")
            .expect("code_challenge")
            .clone();
        let state = params.get("state").expect("state").clone();
        let nonce = params.get("nonce").expect("nonce").clone();

        let code = format!("mock_code_{state}");
        self.inner.lock().await.codes.insert(
            code.clone(),
            IssuedAuthCode {
                client_id,
                redirect_uri,
                code_challenge,
                nonce,
            },
        );
        (code, state)
    }
}

async fn mock_oidc_discovery(State(inner): State<Arc<Mutex<MockOidcInner>>>) -> Json<Value> {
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

async fn mock_oidc_jwks(State(inner): State<Arc<Mutex<MockOidcInner>>>) -> Json<CoreJsonWebKeySet> {
    let guard = inner.lock().await;
    let jwk = guard.signing_key.as_verification_key();
    Json(CoreJsonWebKeySet::new(vec![jwk]))
}

#[derive(Deserialize)]
struct MockTokenForm {
    grant_type: String,
    code: String,
    redirect_uri: String,
    client_id: Option<String>,
    code_verifier: Option<String>,
}

async fn mock_oidc_token(
    State(inner): State<Arc<Mutex<MockOidcInner>>>,
    Form(form): Form<MockTokenForm>,
) -> Result<Json<Value>, (StatusCode, Json<Value>)> {
    if form.grant_type != "authorization_code" {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "unsupported_grant_type"})),
        ));
    }

    let mut guard = inner.lock().await;
    let Some(issued) = guard.codes.remove(&form.code) else {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "invalid_grant"})),
        ));
    };

    if form.redirect_uri != issued.redirect_uri {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "invalid_grant"})),
        ));
    }
    if let Some(ref client_id) = form.client_id
        && client_id != &issued.client_id
    {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "invalid_client"})),
        ));
    }

    // Verify PKCE S256 challenge = BASE64URL_NO_PAD(SHA256(code_verifier)).
    let Some(verifier) = form.code_verifier.as_deref() else {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "invalid_grant"})),
        ));
    };
    let computed_challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
    if computed_challenge != issued.code_challenge {
        return Err((
            StatusCode::BAD_REQUEST,
            Json(json!({"error": "invalid_grant"})),
        ));
    }

    let now = guard.clock.now();
    let mode = guard.mode.clone();

    if matches!(mode, MockIdTokenMode::MissingIdToken) {
        return Ok(Json(json!({
            "access_token": "mock_idp_access_token_never_exposed",
            "token_type": "Bearer",
            "expires_in": 600
        })));
    }

    let id_token_str = match mode {
        MockIdTokenMode::AlgNone => {
            let header_b64 = URL_SAFE_NO_PAD.encode(r#"{"alg":"none","typ":"JWT"}"#);
            let payload_b64 = URL_SAFE_NO_PAD.encode(
                json!({
                    "iss": guard.issuer,
                    "sub": "owner-sub-001",
                    "aud": [issued.client_id],
                    "exp": (now + ChronoDuration::minutes(10)).timestamp(),
                    "iat": now.timestamp(),
                    "nonce": issued.nonce,
                })
                .to_string(),
            );
            format!("{header_b64}.{payload_b64}.")
        }
        MockIdTokenMode::Hs256 => {
            let header_b64 = URL_SAFE_NO_PAD.encode(r#"{"alg":"HS256","typ":"JWT"}"#);
            let payload_b64 = URL_SAFE_NO_PAD.encode(
                json!({
                    "iss": guard.issuer,
                    "sub": "owner-sub-001",
                    "aud": [issued.client_id],
                    "exp": (now + ChronoDuration::minutes(10)).timestamp(),
                    "iat": now.timestamp(),
                    "nonce": issued.nonce,
                })
                .to_string(),
            );
            let fake_sig = URL_SAFE_NO_PAD.encode([0x42u8; 32]);
            format!("{header_b64}.{payload_b64}.{fake_sig}")
        }
        other => {
            let (subject, nonce, audience, azp, issuer_str, iat, exp, tamper) = match other {
                MockIdTokenMode::Valid => (
                    "owner-sub-001".to_string(),
                    issued.nonce,
                    issued.client_id,
                    None,
                    guard.issuer.clone(),
                    now,
                    now + ChronoDuration::minutes(10),
                    false,
                ),
                MockIdTokenMode::WrongSubject(sub) => (
                    sub,
                    issued.nonce,
                    issued.client_id,
                    None,
                    guard.issuer.clone(),
                    now,
                    now + ChronoDuration::minutes(10),
                    false,
                ),
                MockIdTokenMode::WrongNonce(bad_nonce) => (
                    "owner-sub-001".to_string(),
                    bad_nonce,
                    issued.client_id,
                    None,
                    guard.issuer.clone(),
                    now,
                    now + ChronoDuration::minutes(10),
                    false,
                ),
                MockIdTokenMode::WrongAudience(bad_aud) => (
                    "owner-sub-001".to_string(),
                    issued.nonce,
                    bad_aud,
                    None,
                    guard.issuer.clone(),
                    now,
                    now + ChronoDuration::minutes(10),
                    false,
                ),
                MockIdTokenMode::WrongAzp(bad_azp) => (
                    "owner-sub-001".to_string(),
                    issued.nonce,
                    issued.client_id,
                    Some(bad_azp),
                    guard.issuer.clone(),
                    now,
                    now + ChronoDuration::minutes(10),
                    false,
                ),
                MockIdTokenMode::WrongIssuer(bad_iss) => (
                    "owner-sub-001".to_string(),
                    issued.nonce,
                    issued.client_id,
                    None,
                    bad_iss,
                    now,
                    now + ChronoDuration::minutes(10),
                    false,
                ),
                MockIdTokenMode::Expired => (
                    "owner-sub-001".to_string(),
                    issued.nonce,
                    issued.client_id,
                    None,
                    guard.issuer.clone(),
                    now - ChronoDuration::minutes(20),
                    now - ChronoDuration::minutes(5),
                    false,
                ),
                MockIdTokenMode::FutureIssuedAt => (
                    "owner-sub-001".to_string(),
                    issued.nonce,
                    issued.client_id,
                    None,
                    guard.issuer.clone(),
                    now + ChronoDuration::minutes(5),
                    now + ChronoDuration::minutes(15),
                    false,
                ),
                MockIdTokenMode::TamperedPayload => (
                    "owner-sub-001".to_string(),
                    issued.nonce,
                    issued.client_id,
                    None,
                    guard.issuer.clone(),
                    now,
                    now + ChronoDuration::minutes(10),
                    true,
                ),
                MockIdTokenMode::AlgNone
                | MockIdTokenMode::Hs256
                | MockIdTokenMode::MissingIdToken => unreachable!(),
            };

            let mut std_claims = StandardClaims::new(SubjectIdentifier::new(subject))
                .set_email(Some(EndUserEmail::new("owner@example.org".to_string())));
            let mut localized_name = LocalizedClaim::new();
            localized_name.insert(None, openidconnect::EndUserName::new("Owner".to_string()));
            std_claims = std_claims.set_name(Some(localized_name));

            let mut claims = CoreIdTokenClaims::new(
                IssuerUrl::new(issuer_str).expect("valid issuer"),
                vec![Audience::new(audience)],
                exp,
                iat,
                std_claims,
                EmptyAdditionalClaims {},
            )
            .set_nonce(Some(Nonce::new(nonce)));
            if let Some(azp_val) = azp {
                claims = claims.set_authorized_party(Some(ClientId::new(azp_val)));
            }

            let signed = CoreIdToken::new(
                claims,
                &guard.signing_key,
                CoreJwsSigningAlgorithm::EdDsa,
                None,
                None,
            )
            .expect("sign ID token");

            let raw = signed.to_string();
            if tamper {
                let parts: Vec<&str> = raw.split('.').collect();
                assert_eq!(parts.len(), 3);
                let mut payload_bytes = URL_SAFE_NO_PAD.decode(parts[1]).expect("decode payload");
                // Flip a harmless JSON character inside the signed payload without re-signing.
                if let Some(last) = payload_bytes.iter_mut().rev().find(|b| **b == b'1') {
                    *last = b'2';
                }
                let tampered_payload = URL_SAFE_NO_PAD.encode(payload_bytes);
                format!("{}.{}.{}", parts[0], tampered_payload, parts[2])
            } else {
                raw
            }
        }
    };

    Ok(Json(json!({
        "access_token": "mock_idp_access_token_never_exposed",
        "token_type": "Bearer",
        "expires_in": 600,
        "id_token": id_token_str
    })))
}

fn build_test_app(
    env: HashMap<String, String>,
    clock: &TestClock,
    policy: AuthPolicy,
) -> (Router, AppState) {
    let config = Arc::new(ServerConfig::from_map(&env).expect("valid server config"));
    let auth = AuthService::new(
        Arc::clone(&config),
        Arc::new(InMemorySessionStore::new()),
        Arc::new(InMemoryWorkerTokenStore::new()),
        policy,
        clock.as_clock(),
    );
    let state = AppState::with_auth(config, auth);
    let router = build_router(state.clone()).expect("valid router");
    (router, state)
}

fn https_env(issuer: &str) -> HashMap<String, String> {
    let mut env = HashMap::new();
    env.insert(
        "DISPATCH_PUBLIC_URL".into(),
        "https://dispatch.example.org".into(),
    );
    env.insert(
        "DISPATCH_WEB_ORIGIN".into(),
        "https://dispatch.example.org,tauri://localhost".into(),
    );
    env.insert("OIDC_ISSUER_URL".into(), issuer.to_string());
    env.insert("OIDC_CLIENT_ID".into(), "dispatch-client".into());
    env.insert(
        "OIDC_REDIRECT_URI".into(),
        "https://dispatch.example.org/api/v1/auth/callback".into(),
    );
    env.insert(
        "OIDC_DESKTOP_REDIRECT_URI".into(),
        "dispatch://auth/callback".into(),
    );
    env.insert("OIDC_ALLOWED_SUBJECT".into(), "owner-sub-001".into());
    env
}

fn extract_set_cookies(headers: &axum::http::HeaderMap) -> Vec<Cookie<'static>> {
    headers
        .get_all(header::SET_COOKIE)
        .iter()
        .map(|val| {
            Cookie::parse(val.to_str().expect("utf8 Set-Cookie"))
                .expect("parse Set-Cookie")
                .into_owned()
        })
        .collect()
}

fn find_cookie<'a>(cookies: &'a [Cookie<'static>], name: &str) -> &'a Cookie<'static> {
    cookies
        .iter()
        .find(|c| c.name() == name)
        .unwrap_or_else(|| panic!("expected Set-Cookie `{name}` in {cookies:?}"))
}

async fn read_json(response: axum::response::Response) -> (StatusCode, Value, String) {
    let status = response.status();
    let bytes = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("read body");
    let text = String::from_utf8(bytes.to_vec()).expect("utf8 body");
    let value: Value = serde_json::from_str(&text).expect("parse json body");
    (status, value, text)
}

#[tokio::test]
async fn web_oidc_pkce_full_lifecycle_cookie_attributes_csrf_and_revocation() {
    let clock = TestClock::new(Utc::now());
    let idp = MockOidcProvider::start(clock.clone()).await;
    let (app, _state) = build_test_app(https_env(&idp.issuer), &clock, AuthPolicy::default());

    // 1. Initiate Web OIDC + PKCE login.
    let login_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/login")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(login_res.status(), StatusCode::FOUND);
    assert_eq!(
        login_res
            .headers()
            .get(header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );

    let location = login_res
        .headers()
        .get(header::LOCATION)
        .expect("Location redirect")
        .to_str()
        .unwrap();
    let auth_url = Url::parse(location).expect("valid authorize URL");
    let login_cookies = extract_set_cookies(login_res.headers());
    let tx_cookie = find_cookie(&login_cookies, OIDC_TX_COOKIE_NAME);
    assert_eq!(tx_cookie.http_only(), Some(true));
    assert_eq!(tx_cookie.secure(), Some(true));
    assert_eq!(tx_cookie.same_site(), Some(cookie::SameSite::Lax));

    // 2. User completes login at IdP; callback receives code + state + tx cookie.
    let (code, state_param) = idp.authorize_from_url(&auth_url).await;
    let callback_uri = format!("/api/v1/auth/callback?code={code}&state={state_param}");
    let cb_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(&callback_uri)
                .header(
                    header::COOKIE,
                    format!("{OIDC_TX_COOKIE_NAME}={}", tx_cookie.value()),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cb_res.status(), StatusCode::SEE_OTHER);
    assert_eq!(
        cb_res
            .headers()
            .get(header::LOCATION)
            .and_then(|v| v.to_str().ok()),
        Some("https://dispatch.example.org/")
    );
    assert_eq!(
        cb_res
            .headers()
            .get(header::REFERRER_POLICY)
            .and_then(|v| v.to_str().ok()),
        Some("no-referrer")
    );

    let cb_cookies = extract_set_cookies(cb_res.headers());
    let session_cookie = find_cookie(&cb_cookies, SESSION_COOKIE_NAME);
    assert_eq!(session_cookie.http_only(), Some(true));
    assert_eq!(session_cookie.secure(), Some(true));
    assert_eq!(session_cookie.same_site(), Some(cookie::SameSite::Strict));
    assert_eq!(session_cookie.path(), Some("/"));

    let csrf_cookie = find_cookie(&cb_cookies, CSRF_COOKIE_NAME);
    assert_eq!(csrf_cookie.http_only(), None);
    assert_eq!(csrf_cookie.secure(), Some(true));
    assert_eq!(csrf_cookie.same_site(), Some(cookie::SameSite::Strict));

    // Replaying the same callback state must fail closed.
    let replay_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(&callback_uri)
                .header(
                    header::COOKIE,
                    format!("{OIDC_TX_COOKIE_NAME}={}", tx_cookie.value()),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(replay_res.status(), StatusCode::BAD_REQUEST);

    let cookie_header = format!("{SESSION_COOKIE_NAME}={}", session_cookie.value());

    // 3. Call /api/v1/auth/me and confirm owner summary without leaking tokens/secrets.
    let me_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/me")
                .header(header::COOKIE, &cookie_header)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (status, me_json, me_text) = read_json(me_res).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(me_json["subject"], "owner-sub-001");
    assert_eq!(me_json["email"], "owner@example.org");
    assert_eq!(me_json["name"], "Owner");
    assert_eq!(me_json["auth_method"], "web_cookie");
    assert!(!me_text.contains(session_cookie.value()));
    assert!(!me_text.contains(csrf_cookie.value()));
    assert!(!me_text.contains("mock_idp_access_token"));

    // 4. CSRF checks on POST /api/v1/auth/logout:
    //    - Cross-origin rejected (403)
    let bad_origin_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/logout")
                .header(header::COOKIE, &cookie_header)
                .header(header::ORIGIN, "https://evil.example.org")
                .header(CSRF_HEADER_NAME, csrf_cookie.value())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_origin_res.status(), StatusCode::FORBIDDEN);

    //    - Missing Origin rejected (403)
    let missing_origin_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/logout")
                .header(header::COOKIE, &cookie_header)
                .header(CSRF_HEADER_NAME, csrf_cookie.value())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing_origin_res.status(), StatusCode::FORBIDDEN);

    //    - Wrong CSRF header rejected (403)
    let bad_csrf_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/logout")
                .header(header::COOKIE, &cookie_header)
                .header(header::ORIGIN, "https://dispatch.example.org")
                .header(CSRF_HEADER_NAME, "dsp_csrf_wrong")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_csrf_res.status(), StatusCode::FORBIDDEN);

    //    - Valid Origin + CSRF header succeeds and revokes the session!
    let logout_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/logout")
                .header(header::COOKIE, &cookie_header)
                .header(header::ORIGIN, "https://dispatch.example.org")
                .header(CSRF_HEADER_NAME, csrf_cookie.value())
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(logout_res.status(), StatusCode::OK);
    let logout_cookies = extract_set_cookies(logout_res.headers());
    let cleared_session = find_cookie(&logout_cookies, SESSION_COOKIE_NAME);
    assert_eq!(
        cleared_session.max_age(),
        Some(cookie::time::Duration::ZERO)
    );
    assert_eq!(cleared_session.secure(), Some(true));

    // 5. Revoked session cookie is immediately rejected.
    let after_logout_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/me")
                .header(header::COOKIE, &cookie_header)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(after_logout_res.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn desktop_deep_link_pkce_exchange_and_revocation() {
    let clock = TestClock::new(Utc::now());
    let idp = MockOidcProvider::start(clock.clone()).await;
    let (app, _state) = build_test_app(https_env(&idp.issuer), &clock, AuthPolicy::default());

    // 1. Start desktop/Android PKCE flow targeting `dispatch://auth/callback`.
    let start_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/desktop/start")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (status, start_json, _) = read_json(start_res).await;
    assert_eq!(status, StatusCode::OK);

    let auth_url = Url::parse(start_json["authorization_url"].as_str().unwrap()).unwrap();
    let flow_verifier = start_json["flow_verifier"].as_str().unwrap().to_string();
    assert!(!auth_url.as_str().contains(&flow_verifier));
    assert!(
        auth_url
            .query_pairs()
            .any(|(k, v)| k == "redirect_uri" && v == "dispatch://auth/callback")
    );

    let (code, state_param) = idp.authorize_from_url(&auth_url).await;
    assert_eq!(state_param, start_json["state"].as_str().unwrap());

    // Wrong flow_verifier fails closed WITHOUT destroying the legitimate owner's active flow.
    let bad_exchange_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/desktop/exchange")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "code": code,
                        "state": state_param,
                        "flow_verifier": "dsp_fv_hijacked_attempt"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_exchange_res.status(), StatusCode::BAD_REQUEST);

    // 2. The original flow is still intact and exchanges cleanly with the legitimate flow_verifier.
    let exchange_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/desktop/exchange")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "code": code,
                        "state": state_param,
                        "flow_verifier": flow_verifier
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let (status, exchange_json, _) = read_json(exchange_res).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(exchange_json["token_type"], "Bearer");
    assert_eq!(exchange_json["owner"]["subject"], "owner-sub-001");
    let access_token = exchange_json["access_token"].as_str().unwrap().to_string();
    assert!(access_token.starts_with("dsp_own_"));

    // 3. Authenticate owner routes with Bearer token without exposing the token in /me.
    let me_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/me")
                .header(header::AUTHORIZATION, format!("Bearer {access_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (status, me_json, me_text) = read_json(me_res).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(me_json["subject"], "owner-sub-001");
    assert_eq!(me_json["auth_method"], "native_bearer");
    assert!(!me_text.contains(&access_token));

    // Owner native bearer token is rejected on worker-only routes.
    let worker_me_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/worker/me")
                .header(header::AUTHORIZATION, format!("Bearer {access_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(worker_me_res.status(), StatusCode::UNAUTHORIZED);

    // 4. Logout revokes the native bearer token (no browser CSRF required for Bearer auth).
    let logout_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/logout")
                .header(header::AUTHORIZATION, format!("Bearer {access_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(logout_res.status(), StatusCode::OK);

    let after_logout_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/me")
                .header(header::AUTHORIZATION, format!("Bearer {access_token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(after_logout_res.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn fail_closed_checks_for_oidc_claims_subject_config_and_alg_none() {
    let clock = TestClock::new(Utc::now());
    let idp = MockOidcProvider::start(clock.clone()).await;

    // 1. Missing OIDC_ALLOWED_SUBJECT fails closed on both web and desktop endpoints.
    let mut missing_sub_env = https_env(&idp.issuer);
    missing_sub_env.remove("OIDC_ALLOWED_SUBJECT");
    let (missing_sub_app, _) = build_test_app(missing_sub_env, &clock, AuthPolicy::default());

    let res = missing_sub_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/login")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);

    let res = missing_sub_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/desktop/start")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);

    // /api/v1/meta reports oidc_configured: false when OIDC_ALLOWED_SUBJECT is missing.
    let meta_res = missing_sub_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/meta")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (meta_status, meta_json, _) = read_json(meta_res).await;
    assert_eq!(meta_status, StatusCode::OK);
    assert_eq!(meta_json["oidc_configured"], false);

    // 2. Non-localhost plaintext HTTP deployment fails closed for BOTH web AND desktop OIDC flows.
    let mut insecure_http_env = https_env(&idp.issuer);
    insecure_http_env.insert(
        "DISPATCH_PUBLIC_URL".into(),
        "http://dispatch.internal:8080".into(),
    );
    let (insecure_app, insecure_state) =
        build_test_app(insecure_http_env, &clock, AuthPolicy::default());
    assert_eq!(
        insecure_state.auth.cookie_security(),
        CookieSecurityPolicy::InsecureNonLoopbackHttp
    );
    assert!(insecure_state.auth.cookie_security().secure_flag());
    let res = insecure_app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/login")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::SERVICE_UNAVAILABLE);

    let desktop_start_insecure = insecure_app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/desktop/start")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        desktop_start_insecure.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );

    let desktop_exchange_insecure = insecure_app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/desktop/exchange")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "code": "abc",
                        "state": "def",
                        "flow_verifier": "ghi"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        desktop_exchange_insecure.status(),
        StatusCode::SERVICE_UNAVAILABLE
    );

    // 3. Localhost HTTP dev mode permits web login without `Secure` flag.
    let mut local_dev_env = HashMap::new();
    local_dev_env.insert("DISPATCH_PUBLIC_URL".into(), "http://localhost:8080".into());
    local_dev_env.insert("DISPATCH_WEB_ORIGIN".into(), "http://localhost:5173".into());
    local_dev_env.insert("OIDC_ISSUER_URL".into(), idp.issuer.clone());
    local_dev_env.insert("OIDC_CLIENT_ID".into(), "dispatch-client".into());
    local_dev_env.insert(
        "OIDC_REDIRECT_URI".into(),
        "http://localhost:5173/api/v1/auth/callback".into(),
    );
    local_dev_env.insert("OIDC_ALLOWED_SUBJECT".into(), "owner-sub-001".into());
    let (local_app, local_state) = build_test_app(local_dev_env, &clock, AuthPolicy::default());
    assert_eq!(
        local_state.auth.cookie_security(),
        CookieSecurityPolicy::LocalDevHttp
    );
    let login_res = local_app
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/login")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(login_res.status(), StatusCode::FOUND);
    let login_cookies = extract_set_cookies(login_res.headers());
    let tx_cookie = find_cookie(&login_cookies, OIDC_TX_COOKIE_NAME);
    assert_eq!(tx_cookie.secure(), None);

    // 4. Exhaustive negative ID-token & callback verification matrix.
    let (app, _) = build_test_app(https_env(&idp.issuer), &clock, AuthPolicy::default());

    let negative_cases = [
        (
            "wrong_subject",
            MockIdTokenMode::WrongSubject("attacker-sub-999".to_string()),
            StatusCode::FORBIDDEN,
        ),
        (
            "wrong_nonce",
            MockIdTokenMode::WrongNonce("mismatched-nonce".to_string()),
            StatusCode::UNAUTHORIZED,
        ),
        (
            "wrong_audience",
            MockIdTokenMode::WrongAudience("other-client-id".to_string()),
            StatusCode::UNAUTHORIZED,
        ),
        (
            "wrong_azp",
            MockIdTokenMode::WrongAzp("other-azp-client".to_string()),
            StatusCode::UNAUTHORIZED,
        ),
        (
            "wrong_issuer",
            MockIdTokenMode::WrongIssuer("https://evil-idp.example.org".to_string()),
            StatusCode::UNAUTHORIZED,
        ),
        (
            "expired",
            MockIdTokenMode::Expired,
            StatusCode::UNAUTHORIZED,
        ),
        (
            "future_iat",
            MockIdTokenMode::FutureIssuedAt,
            StatusCode::UNAUTHORIZED,
        ),
        (
            "tampered_payload",
            MockIdTokenMode::TamperedPayload,
            StatusCode::UNAUTHORIZED,
        ),
        (
            "alg_none",
            MockIdTokenMode::AlgNone,
            StatusCode::UNAUTHORIZED,
        ),
        ("hs256", MockIdTokenMode::Hs256, StatusCode::UNAUTHORIZED),
        (
            "missing_id_token",
            MockIdTokenMode::MissingIdToken,
            StatusCode::UNAUTHORIZED,
        ),
    ];

    for (label, mode, expected_status) in negative_cases {
        idp.set_mode(mode).await;

        let login_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri("/api/v1/auth/login")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(login_res.status(), StatusCode::FOUND, "login for {label}");
        let auth_url = Url::parse(
            login_res
                .headers()
                .get(header::LOCATION)
                .unwrap()
                .to_str()
                .unwrap(),
        )
        .unwrap();
        let tx_cookie = find_cookie(
            &extract_set_cookies(login_res.headers()),
            OIDC_TX_COOKIE_NAME,
        )
        .value()
        .to_string();
        let (code, state_param) = idp.authorize_from_url(&auth_url).await;

        let cb_res = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(format!(
                        "/api/v1/auth/callback?code={code}&state={state_param}"
                    ))
                    .header(header::COOKIE, format!("{OIDC_TX_COOKIE_NAME}={tx_cookie}"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(cb_res.status(), expected_status, "case `{label}`");
        let err_cookies = extract_set_cookies(cb_res.headers());
        assert!(
            err_cookies.iter().all(|c| c.name() == OIDC_TX_COOKIE_NAME
                && c.max_age() == Some(cookie::time::Duration::ZERO)),
            "case `{label}` must only clear tx cookie and never issue session/csrf cookies: {err_cookies:?}"
        );
        let (_, _, err_text) = read_json(cb_res).await;
        assert!(!err_text.contains(&code));
        assert!(!err_text.contains(&state_param));
        assert!(!err_text.contains(&tx_cookie));
    }

    // 5. Bad state & missing tx cookie rejected with 400.
    idp.set_mode(MockIdTokenMode::Valid).await;
    let bad_state_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/callback?code=fake&state=unknown-state")
                .header(header::COOKIE, format!("{OIDC_TX_COOKIE_NAME}=dsp_tx_fake"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad_state_res.status(), StatusCode::BAD_REQUEST);

    // 6. JWKS key rotation succeeds via single-shot metadata refresh.
    let login_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/login")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let auth_url = Url::parse(
        login_res
            .headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap(),
    )
    .unwrap();
    let tx_cookie = find_cookie(
        &extract_set_cookies(login_res.headers()),
        OIDC_TX_COOKIE_NAME,
    )
    .value()
    .to_string();
    let (code, state_param) = idp.authorize_from_url(&auth_url).await;

    // Advance past the 5s refresh rate limit and rotate the IdP signing key.
    clock.advance_secs(10);
    idp.rotate_signing_key("test-key-2").await;

    let rotated_cb_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/api/v1/auth/callback?code={code}&state={state_param}"
                ))
                .header(header::COOKIE, format!("{OIDC_TX_COOKIE_NAME}={tx_cookie}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(rotated_cb_res.status(), StatusCode::SEE_OTHER);
}

#[tokio::test]
async fn worker_bearer_token_lifecycle_boundaries_expiration_and_redaction() {
    let clock = TestClock::new(Utc::now());
    let idp = MockOidcProvider::start(clock.clone()).await;
    let (app, state) = build_test_app(https_env(&idp.issuer), &clock, AuthPolicy::default());

    // Complete a desktop login so the owner can issue and revoke worker tokens via HTTP.
    let start_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/desktop/start")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (_, start_json, _) = read_json(start_res).await;
    let auth_url = Url::parse(start_json["authorization_url"].as_str().unwrap()).unwrap();
    let (code, state_param) = idp.authorize_from_url(&auth_url).await;
    let ex_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/desktop/exchange")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "code": code,
                        "state": state_param,
                        "flow_verifier": start_json["flow_verifier"].as_str().unwrap()
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let (_, ex_json, _) = read_json(ex_res).await;
    let owner_bearer = ex_json["access_token"].as_str().unwrap().to_string();

    // 1. Owner issues a revocable worker bearer token bound to (org_id, agent_id).
    let issue_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/worker-tokens")
                .header(header::AUTHORIZATION, format!("Bearer {owner_bearer}"))
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "org_id": "org_dispatch",
                        "agent_id": "agent_builder_1",
                        "label": "mcp-bridge-1",
                        "ttl_secs": 3600
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let (status, issue_json, _) = read_json(issue_res).await;
    assert_eq!(status, StatusCode::CREATED);
    let token_id = issue_json["token_id"].as_str().unwrap().to_string();
    let worker_bearer = issue_json["bearer_token"].as_str().unwrap().to_string();
    assert!(worker_bearer.starts_with("dsp_wrk_"));

    // Verify stored record redacts hashes and never stores the raw bearer token.
    let stored = state
        .auth
        .worker_tokens()
        .find_by_id(&dispatch_core::CredentialId::new(&token_id).unwrap())
        .await
        .unwrap()
        .expect("stored worker token record");
    let debug_record = format!("{stored:?}");
    assert!(debug_record.contains("[REDACTED]"));
    assert!(!debug_record.contains(&worker_bearer));

    // 2. Valid worker bearer authenticates WorkerPrincipal on /api/v1/worker/me without secret leakage.
    let worker_me_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/worker/me")
                .header(header::AUTHORIZATION, format!("Bearer {worker_bearer}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (status, worker_json, worker_text) = read_json(worker_me_res).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(worker_json["token_id"], token_id);
    assert_eq!(worker_json["org_id"], "org_dispatch");
    assert_eq!(worker_json["agent_id"], "agent_builder_1");
    assert_eq!(worker_json["label"], "mcp-bridge-1");
    assert!(!worker_text.contains(&worker_bearer));

    // 3. Strict boundary separation: worker token is REJECTED on every owner route.
    for (method, uri) in [
        (Method::GET, "/api/v1/auth/me"),
        (Method::POST, "/api/v1/auth/logout"),
        (Method::POST, "/api/v1/auth/worker-tokens"),
    ] {
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .header(header::AUTHORIZATION, format!("Bearer {worker_bearer}"))
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(
            res.status(),
            StatusCode::UNAUTHORIZED,
            "worker token must be rejected on owner route {uri}"
        );
    }

    // Even if a valid web session cookie is ALSO attached, sending a worker Authorization header
    // must fail closed (never silently fall back to cookie auth).
    let login_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/login")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let auth_url = Url::parse(
        login_res
            .headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap(),
    )
    .unwrap();
    let tx_cookie = find_cookie(
        &extract_set_cookies(login_res.headers()),
        OIDC_TX_COOKIE_NAME,
    )
    .value()
    .to_string();
    let (code, state_param) = idp.authorize_from_url(&auth_url).await;
    let cb_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/api/v1/auth/callback?code={code}&state={state_param}"
                ))
                .header(header::COOKIE, format!("{OIDC_TX_COOKIE_NAME}={tx_cookie}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let web_session_cookie =
        find_cookie(&extract_set_cookies(cb_res.headers()), SESSION_COOKIE_NAME)
            .value()
            .to_string();

    let mixed_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/me")
                .header(header::AUTHORIZATION, format!("Bearer {worker_bearer}"))
                .header(
                    header::COOKIE,
                    format!("{SESSION_COOKIE_NAME}={web_session_cookie}"),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(mixed_res.status(), StatusCode::UNAUTHORIZED);

    // Owner web cookie is rejected on worker-only route.
    let cookie_on_worker = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/worker/me")
                .header(
                    header::COOKIE,
                    format!("{SESSION_COOKIE_NAME}={web_session_cookie}"),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cookie_on_worker.status(), StatusCode::UNAUTHORIZED);

    // 4. Owner revokes the worker token -> immediately rejected with 401.
    let revoke_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri(format!("/api/v1/auth/worker-tokens/{token_id}/revoke"))
                .header(header::AUTHORIZATION, format!("Bearer {owner_bearer}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (status, revoke_json, _) = read_json(revoke_res).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(revoke_json["revoked"], true);

    let revoked_use = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/worker/me")
                .header(header::AUTHORIZATION, format!("Bearer {worker_bearer}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(revoked_use.status(), StatusCode::UNAUTHORIZED);

    // 5. Issued worker token expires cleanly once the clock reaches expires_at.
    let short_lived = state
        .auth
        .issue_worker_token(
            OrgId::new("org_dispatch").unwrap(),
            AgentId::new("agent_short").unwrap(),
            None,
            Some(60),
        )
        .await
        .expect("issue short-lived worker token");
    let debug_issued = format!("{short_lived:?}");
    assert!(debug_issued.contains("[REDACTED]"));
    assert!(!debug_issued.contains(short_lived.bearer_token.expose()));

    let ok_before_exp = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/worker/me")
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", short_lived.bearer_token.expose()),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_before_exp.status(), StatusCode::OK);

    clock.advance_secs(60);

    let expired_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/worker/me")
                .header(
                    header::AUTHORIZATION,
                    format!("Bearer {}", short_lived.bearer_token.expose()),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(expired_res.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn rejects_cross_flow_state_expired_sessions_conflicting_cookies_and_idp_errors() {
    let clock = TestClock::new(Utc::now());
    let idp = MockOidcProvider::start(clock.clone()).await;
    let policy = AuthPolicy {
        pending_flow_ttl_secs: 60,
        web_session_ttl_secs: 120,
        native_session_ttl_secs: 120,
        ..AuthPolicy::default()
    };
    let (app, _) = build_test_app(https_env(&idp.issuer), &clock, policy);

    // 1. Cross-flow state confusion: web state submitted to desktop exchange must fail.
    let web_login_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/login")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let web_auth_url = Url::parse(
        web_login_res
            .headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap(),
    )
    .unwrap();
    let web_tx = find_cookie(
        &extract_set_cookies(web_login_res.headers()),
        OIDC_TX_COOKIE_NAME,
    )
    .value()
    .to_string();
    let (web_code, web_state) = idp.authorize_from_url(&web_auth_url).await;

    let cross_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/desktop/exchange")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "code": web_code,
                        "state": web_state,
                        "flow_verifier": web_tx
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cross_res.status(), StatusCode::BAD_REQUEST);

    // 2. IdP error callback discards pending state and returns 401 without echoing errors.
    let web_login_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/login")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let web_auth_url = Url::parse(
        web_login_res
            .headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap(),
    )
    .unwrap();
    let web_tx = find_cookie(
        &extract_set_cookies(web_login_res.headers()),
        OIDC_TX_COOKIE_NAME,
    )
    .value()
    .to_string();
    let (code, state_param) = idp.authorize_from_url(&web_auth_url).await;

    let idp_err_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/api/v1/auth/callback?error=access_denied&state={state_param}"
                ))
                .header(header::COOKIE, format!("{OIDC_TX_COOKIE_NAME}={web_tx}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(idp_err_res.status(), StatusCode::UNAUTHORIZED);

    // State was discarded, so even trying to complete it with the real code fails.
    let after_err_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/api/v1/auth/callback?code={code}&state={state_param}"
                ))
                .header(header::COOKIE, format!("{OIDC_TX_COOKIE_NAME}={web_tx}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(after_err_res.status(), StatusCode::BAD_REQUEST);

    // 3. Expired pending PKCE flow is rejected cleanly.
    let start_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/desktop/start")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (_, start_json, _) = read_json(start_res).await;
    let auth_url = Url::parse(start_json["authorization_url"].as_str().unwrap()).unwrap();
    let (code, state_param) = idp.authorize_from_url(&auth_url).await;

    clock.advance_secs(60);

    let expired_flow_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/desktop/exchange")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "code": code,
                        "state": state_param,
                        "flow_verifier": start_json["flow_verifier"].as_str().unwrap()
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(expired_flow_res.status(), StatusCode::BAD_REQUEST);

    // 4. Conflicting duplicate session cookies fail closed, and sessions expire at TTL.
    let login_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/login")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let auth_url = Url::parse(
        login_res
            .headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap(),
    )
    .unwrap();
    let tx_cookie = find_cookie(
        &extract_set_cookies(login_res.headers()),
        OIDC_TX_COOKIE_NAME,
    )
    .value()
    .to_string();
    let (code, state_param) = idp.authorize_from_url(&auth_url).await;
    let cb_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/api/v1/auth/callback?code={code}&state={state_param}"
                ))
                .header(header::COOKIE, format!("{OIDC_TX_COOKIE_NAME}={tx_cookie}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let session_cookie = find_cookie(&extract_set_cookies(cb_res.headers()), SESSION_COOKIE_NAME)
        .value()
        .to_string();

    let dup_cookie_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/me")
                .header(
                    header::COOKIE,
                    format!(
                        "{SESSION_COOKIE_NAME}={session_cookie}; {SESSION_COOKIE_NAME}=dsp_sess_forged"
                    ),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(dup_cookie_res.status(), StatusCode::UNAUTHORIZED);

    clock.advance_secs(120);

    let expired_session_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/me")
                .header(
                    header::COOKIE,
                    format!("{SESSION_COOKIE_NAME}={session_cookie}"),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(expired_session_res.status(), StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn csrf_endpoint_flow_saturation_store_pruning_input_caps_and_bound_error_discard() {
    let clock = TestClock::new(Utc::now());
    let idp = MockOidcProvider::start(clock.clone()).await;

    let session_store = Arc::new(InMemorySessionStore::new());
    let worker_store = Arc::new(InMemoryWorkerTokenStore::new());
    let config = Arc::new(ServerConfig::from_map(&https_env(&idp.issuer)).expect("valid config"));
    let policy = AuthPolicy {
        max_pending_flows: 2,
        web_session_ttl_secs: 60,
        native_session_ttl_secs: 60,
        default_worker_token_ttl_secs: 60,
        ..AuthPolicy::default()
    };
    let auth = AuthService::new(
        Arc::clone(&config),
        Arc::clone(&session_store) as _,
        Arc::clone(&worker_store) as _,
        policy,
        clock.as_clock(),
    );
    let state = AppState::with_auth(config, auth);
    let app = build_router(state.clone()).expect("valid router");

    // 1. Partitioned saturation: filling Web slots to max_pending_flows (2) returns 429 on
    //    the 3rd Web login WITHOUT evicting slot 1 and WITHOUT starving Desktop starts.
    let owner_login = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/login")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(owner_login.status(), StatusCode::FOUND);
    let owner_auth_url = Url::parse(
        owner_login
            .headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap(),
    )
    .unwrap();
    let owner_tx = find_cookie(
        &extract_set_cookies(owner_login.headers()),
        OIDC_TX_COOKIE_NAME,
    )
    .value()
    .to_string();
    let (owner_code, owner_state) = idp.authorize_from_url(&owner_auth_url).await;

    // Fill the 2nd Web slot.
    let second_web_login = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/login")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(second_web_login.status(), StatusCode::FOUND);

    // 3rd concurrent Web flow is rejected with 429 rather than evicting slot 1.
    let saturated_web_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/login")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(saturated_web_res.status(), StatusCode::TOO_MANY_REQUESTS);

    // Desktop partition is isolated from Web bursts and still succeeds cleanly.
    let desktop_start = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/desktop/start")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(desktop_start.status(), StatusCode::OK);
    let (_, desktop_start_json, _) = read_json(desktop_start).await;
    let desktop_state = desktop_start_json["state"].as_str().unwrap().to_string();
    let desktop_verifier = desktop_start_json["flow_verifier"]
        .as_str()
        .unwrap()
        .to_string();
    let desktop_auth_url =
        Url::parse(desktop_start_json["authorization_url"].as_str().unwrap()).unwrap();
    let (desktop_code, _) = idp.authorize_from_url(&desktop_auth_url).await;

    // 2. Unbound web_callback error OR code queries CANNOT cancel the active Desktop flow
    //    AND must NOT wipe the browser's unrelated `dispatch_oidc_tx` cookie.
    let cancel_desktop_err = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/api/v1/auth/callback?error=access_denied&state={desktop_state}"
                ))
                .header(header::COOKIE, format!("{OIDC_TX_COOKIE_NAME}={owner_tx}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cancel_desktop_err.status(), StatusCode::UNAUTHORIZED);
    assert!(
        cancel_desktop_err
            .headers()
            .get(header::SET_COOKIE)
            .is_none(),
        "unbound error callback must not clear unrelated dispatch_oidc_tx cookie"
    );

    let cancel_desktop_code = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/api/v1/auth/callback?code=junk&state={desktop_state}"
                ))
                .header(header::COOKIE, format!("{OIDC_TX_COOKIE_NAME}={owner_tx}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cancel_desktop_code.status(), StatusCode::BAD_REQUEST);
    assert!(
        cancel_desktop_code
            .headers()
            .get(header::SET_COOKIE)
            .is_none(),
        "unbound InvalidCallback must not clear unrelated dispatch_oidc_tx cookie"
    );

    // Desktop flow is still intact and exchanges cleanly!
    let desktop_ok = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/desktop/exchange")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "code": desktop_code,
                        "state": desktop_state,
                        "flow_verifier": desktop_verifier
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    let (status, desktop_ex_json, _) = read_json(desktop_ok).await;
    assert_eq!(status, StatusCode::OK);
    let native_bearer = desktop_ex_json["access_token"]
        .as_str()
        .unwrap()
        .to_string();

    // NativeBearer calling GET /api/v1/auth/csrf is rejected with 400.
    let native_csrf_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/csrf")
                .header(header::AUTHORIZATION, format!("Bearer {native_bearer}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(native_csrf_res.status(), StatusCode::BAD_REQUEST);

    // Owner's original web flow was NOT evicted during saturation and still completes!
    let owner_cb = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(format!(
                    "/api/v1/auth/callback?code={owner_code}&state={owner_state}"
                ))
                .header(header::COOKIE, format!("{OIDC_TX_COOKIE_NAME}={owner_tx}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(owner_cb.status(), StatusCode::SEE_OTHER);
    let owner_cb_cookies = extract_set_cookies(owner_cb.headers());
    let session_cookie = find_cookie(&owner_cb_cookies, SESSION_COOKIE_NAME)
        .value()
        .to_string();
    let initial_csrf = find_cookie(&owner_cb_cookies, CSRF_COOKIE_NAME)
        .value()
        .to_string();

    // 3. GET /api/v1/auth/csrf is safe and idempotent (supporting split-host deployments
    //    and concurrent browser tabs without mutating session state or invalidating tokens).
    let csrf_res_1 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/csrf")
                .header(
                    header::COOKIE,
                    format!("{SESSION_COOKIE_NAME}={session_cookie}"),
                )
                .header(header::ORIGIN, "https://dispatch.example.org")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(csrf_res_1.headers().get(header::SET_COOKIE).is_none());
    let (status, csrf_json_1, _) = read_json(csrf_res_1).await;
    assert_eq!(status, StatusCode::OK);
    let fetched_csrf_1 = csrf_json_1["csrf_token"].as_str().unwrap().to_string();
    assert_eq!(fetched_csrf_1, initial_csrf);

    // Repeated / concurrent GET /api/v1/auth/csrf returns the exact same token without invalidation.
    let csrf_res_2 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/csrf")
                .header(
                    header::COOKIE,
                    format!("{SESSION_COOKIE_NAME}={session_cookie}"),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (status, csrf_json_2, _) = read_json(csrf_res_2).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(csrf_json_2["csrf_token"].as_str().unwrap(), initial_csrf);

    // Original tab's CSRF token remains valid on state-changing mutations.
    let logout_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/logout")
                .header(
                    header::COOKIE,
                    format!("{SESSION_COOKIE_NAME}={session_cookie}"),
                )
                .header(header::ORIGIN, "https://dispatch.example.org")
                .header(CSRF_HEADER_NAME, &fetched_csrf_1)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(logout_res.status(), StatusCode::OK);

    // 4. Oversized code/state/flow_verifier rejected immediately with 400.
    let huge = "a".repeat(3000);
    let oversized_desktop = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/desktop/exchange")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "code": huge,
                        "state": "short",
                        "flow_verifier": "short"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(oversized_desktop.status(), StatusCode::BAD_REQUEST);

    // 5. Lazy store pruning retains unexpired revoked audit records until expires_at,
    //    and prunes expired records cleanly on subsequent inserts.
    let t1 = state
        .auth
        .issue_worker_token(
            OrgId::new("org_dispatch").unwrap(),
            AgentId::new("agent_1").unwrap(),
            None,
            Some(30),
        )
        .await
        .unwrap();
    state
        .auth
        .revoke_worker_token(&t1.record.token_id)
        .await
        .unwrap();
    // Unexpired revoked record is retained by purge_expired for auditability while blocked from auth.
    assert_eq!(
        state
            .auth
            .worker_tokens()
            .purge_expired(clock.now())
            .await
            .unwrap(),
        0
    );
    assert!(
        state
            .auth
            .worker_tokens()
            .find_by_id(&t1.record.token_id)
            .await
            .unwrap()
            .is_some()
    );
    assert!(
        state
            .auth
            .authenticate_worker_token(t1.bearer_token.expose())
            .await
            .is_err()
    );

    clock.advance_secs(65);
    // Once past expires_at, issuing a fresh worker token lazily prunes the expired record.
    let _t2 = state
        .auth
        .issue_worker_token(
            OrgId::new("org_dispatch").unwrap(),
            AgentId::new("agent_2").unwrap(),
            None,
            Some(60),
        )
        .await
        .unwrap();
    assert_eq!(worker_store.len().await, 1);

    // Creating a new session lazily prunes the expired sessions automatically.
    assert!(session_store.len().await >= 1);
    let fresh_start = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/desktop/start")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let (_, fresh_start_json, _) = read_json(fresh_start).await;
    let fresh_url = Url::parse(fresh_start_json["authorization_url"].as_str().unwrap()).unwrap();
    let (fresh_code, fresh_state) = idp.authorize_from_url(&fresh_url).await;
    let fresh_ex = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/desktop/exchange")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "code": fresh_code,
                        "state": fresh_state,
                        "flow_verifier": fresh_start_json["flow_verifier"].as_str().unwrap()
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fresh_ex.status(), StatusCode::OK);
    // Both previous expired sessions were lazily pruned, leaving only the new one.
    assert_eq!(session_store.len().await, 1);

    // Replaying the consumed desktop exchange fails closed with 400.
    let replay_desktop = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/desktop/exchange")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "code": fresh_code,
                        "state": fresh_state,
                        "flow_verifier": fresh_start_json["flow_verifier"].as_str().unwrap()
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(replay_desktop.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn login_csrf_tx_binding_single_origin_worker_token_csrf_and_safe_rejections() {
    let clock = TestClock::new(Utc::now());
    let idp = MockOidcProvider::start(clock.clone()).await;

    // Single-origin HTTPS deployment: DISPATCH_WEB_ORIGIN contains only an http dev origin and
    // tauri://, while the browser talks directly to DISPATCH_PUBLIC_URL (https://dispatch.example.org).
    let mut env = https_env(&idp.issuer);
    env.insert(
        "DISPATCH_WEB_ORIGIN".into(),
        "http://localhost:5173,tauri://localhost".into(),
    );
    let (app, _) = build_test_app(env, &clock, AuthPolicy::default());

    // 1. Start a valid web login flow.
    let login_res = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/login")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(login_res.status(), StatusCode::FOUND);
    let auth_url = Url::parse(
        login_res
            .headers()
            .get(header::LOCATION)
            .unwrap()
            .to_str()
            .unwrap(),
    )
    .unwrap();
    let real_tx = find_cookie(
        &extract_set_cookies(login_res.headers()),
        OIDC_TX_COOKIE_NAME,
    )
    .value()
    .to_string();
    let (code, state_param) = idp.authorize_from_url(&auth_url).await;
    let callback_uri = format!("/api/v1/auth/callback?code={code}&state={state_param}");

    // Missing dispatch_oidc_tx -> 400 invalid_callback, no Set-Cookie, flow preserved.
    let missing_tx = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(&callback_uri)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing_tx.status(), StatusCode::BAD_REQUEST);
    assert!(missing_tx.headers().get(header::SET_COOKIE).is_none());

    // Empty/malformed dispatch_oidc_tx -> 400 invalid_callback (not 401), flow preserved.
    let empty_tx = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(&callback_uri)
                .header(header::COOKIE, format!("{OIDC_TX_COOKIE_NAME}="))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(empty_tx.status(), StatusCode::BAD_REQUEST);

    // Mismatched dispatch_oidc_tx on a valid web state -> 400 invalid_callback, flow preserved.
    let wrong_tx = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(&callback_uri)
                .header(
                    header::COOKIE,
                    format!("{OIDC_TX_COOKIE_NAME}=dsp_tx_wrong"),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(wrong_tx.status(), StatusCode::BAD_REQUEST);
    assert!(wrong_tx.headers().get(header::SET_COOKIE).is_none());

    // Legitimate owner completes callback with the real tx cookie (alongside an unrelated flag cookie).
    let ok_cb = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(&callback_uri)
                .header(
                    header::COOKIE,
                    format!("unrelated_flag; {OIDC_TX_COOKIE_NAME}={real_tx}"),
                )
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_cb.status(), StatusCode::SEE_OTHER);
    let cb_cookies = extract_set_cookies(ok_cb.headers());
    let session_cookie = find_cookie(&cb_cookies, SESSION_COOKIE_NAME)
        .value()
        .to_string();
    let csrf_token = find_cookie(&cb_cookies, CSRF_COOKIE_NAME)
        .value()
        .to_string();

    // 2. Cookie-authenticated POST /api/v1/auth/worker-tokens enforces CSRF:
    //    - Plaintext http:// origin is rejected under CookieSecurityPolicy::Secure (403)
    let http_origin_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/worker-tokens")
                .header(
                    header::COOKIE,
                    format!("flag_only; {SESSION_COOKIE_NAME}={session_cookie}"),
                )
                .header(header::ORIGIN, "http://localhost:5173")
                .header(CSRF_HEADER_NAME, &csrf_token)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({"org_id": "org_1", "agent_id": "agent_1"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(http_origin_res.status(), StatusCode::FORBIDDEN);

    //    - Missing CSRF header rejected (403)
    let missing_csrf_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/worker-tokens")
                .header(
                    header::COOKIE,
                    format!("{SESSION_COOKIE_NAME}={session_cookie}"),
                )
                .header(header::ORIGIN, "https://dispatch.example.org")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({"org_id": "org_1", "agent_id": "agent_1"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(missing_csrf_res.status(), StatusCode::FORBIDDEN);

    //    - Single-origin DISPATCH_PUBLIC_URL + valid CSRF header succeeds (201)
    let ok_worker_issue = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/worker-tokens")
                .header(
                    header::COOKIE,
                    format!("flag_only; {SESSION_COOKIE_NAME}={session_cookie}"),
                )
                .header(header::ORIGIN, "https://dispatch.example.org")
                .header(CSRF_HEADER_NAME, &csrf_token)
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({"org_id": "org_1", "agent_id": "agent_1"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok_worker_issue.status(), StatusCode::CREATED);

    // 3. Malformed JSON payloads return 400 with Cache-Control: no-store and never reflect body.
    let bad_json = r#"{"secret_payload_marker": invalid_json"#;
    let bad_json_res = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/desktop/exchange")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(bad_json))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        bad_json_res
            .headers()
            .get(header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-store")
    );
    let (status, _, text) = read_json(bad_json_res).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(!text.contains("secret_payload_marker"));
}

#[tokio::test]
async fn oidc_discovery_coalesces_concurrent_requests_deterministically() {
    let clock = TestClock::new(Utc::now());
    let discovery_hits = Arc::new(AtomicI64::new(0));
    let entered = Arc::new(tokio::sync::Notify::new());
    let release = Arc::new(tokio::sync::Notify::new());
    let signing_key = Arc::new(generate_ephemeral_ed25519_key("single-flight-key"));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let issuer = format!("http://{addr}");

    let disc_hits_clone = Arc::clone(&discovery_hits);
    let entered_clone = Arc::clone(&entered);
    let release_clone = Arc::clone(&release);
    let issuer_for_disc = issuer.clone();
    let key_for_jwks = Arc::clone(&signing_key);

    let mock_app = Router::new()
        .route(
            "/.well-known/openid-configuration",
            get(move || {
                let hits = Arc::clone(&disc_hits_clone);
                let entered = Arc::clone(&entered_clone);
                let release = Arc::clone(&release_clone);
                let iss = issuer_for_disc.clone();
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    entered.notify_one();
                    release.notified().await;
                    Json(json!({
                        "issuer": iss,
                        "authorization_endpoint": format!("{iss}/authorize"),
                        "token_endpoint": format!("{iss}/token"),
                        "jwks_uri": format!("{iss}/jwks"),
                        "response_types_supported": ["code"],
                        "subject_types_supported": ["public"],
                        "id_token_signing_alg_values_supported": ["EdDSA"],
                        "code_challenge_methods_supported": ["S256"]
                    }))
                }
            }),
        )
        .route(
            "/jwks",
            get(move || {
                let key = Arc::clone(&key_for_jwks);
                async move { Json(CoreJsonWebKeySet::new(vec![key.as_verification_key()])) }
            }),
        );
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, mock_app).await;
    });

    let (app, _) = build_test_app(https_env(&issuer), &clock, AuthPolicy::default());

    // Spawn 5 concurrent /login calls; the first enters discovery and pauses on `release`
    // while the other 4 queue behind `refresh_lock`.
    let mut tasks = Vec::new();
    for _ in 0..5 {
        let app_clone = app.clone();
        tasks.push(tokio::spawn(async move {
            app_clone
                .oneshot(
                    Request::builder()
                        .uri("/api/v1/auth/login")
                        .body(Body::empty())
                        .unwrap(),
                )
                .await
                .unwrap()
                .status()
        }));
    }

    entered.notified().await;
    tokio::task::yield_now().await;
    release.notify_one();

    for task in tasks {
        assert_eq!(task.await.unwrap(), StatusCode::FOUND);
    }
    assert_eq!(discovery_hits.load(Ordering::SeqCst), 1);
    handle.abort();
}

#[tokio::test]
async fn oidc_discovery_failure_backoff_and_backward_clock_jump_recovery() {
    let clock = TestClock::new(Utc::now());
    let discovery_hits = Arc::new(AtomicI64::new(0));
    let should_fail = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let signing_key = Arc::new(generate_ephemeral_ed25519_key("backoff-key"));

    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let issuer = format!("http://{addr}");

    let disc_hits_clone = Arc::clone(&discovery_hits);
    let should_fail_clone = Arc::clone(&should_fail);
    let issuer_for_disc = issuer.clone();
    let key_for_jwks = Arc::clone(&signing_key);

    let mock_app = Router::new()
        .route(
            "/.well-known/openid-configuration",
            get(move || {
                let hits = Arc::clone(&disc_hits_clone);
                let fail = Arc::clone(&should_fail_clone);
                let iss = issuer_for_disc.clone();
                async move {
                    hits.fetch_add(1, Ordering::SeqCst);
                    if fail.load(Ordering::SeqCst) {
                        return (
                            StatusCode::INTERNAL_SERVER_ERROR,
                            Json(json!({"error": "idp_down"})),
                        );
                    }
                    (
                        StatusCode::OK,
                        Json(json!({
                            "issuer": iss,
                            "authorization_endpoint": format!("{iss}/authorize"),
                            "token_endpoint": format!("{iss}/token"),
                            "jwks_uri": format!("{iss}/jwks"),
                            "response_types_supported": ["code"],
                            "subject_types_supported": ["public"],
                            "id_token_signing_alg_values_supported": ["EdDSA"],
                            "code_challenge_methods_supported": ["S256"]
                        })),
                    )
                }
            }),
        )
        .route(
            "/jwks",
            get(move || {
                let key = Arc::clone(&key_for_jwks);
                async move { Json(CoreJsonWebKeySet::new(vec![key.as_verification_key()])) }
            }),
        );
    let handle = tokio::spawn(async move {
        let _ = axum::serve(listener, mock_app).await;
    });

    let (app, _) = build_test_app(https_env(&issuer), &clock, AuthPolicy::default());

    // 1. First failure records backoff.
    let res1 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/login")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res1.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(discovery_hits.load(Ordering::SeqCst), 1);

    // 2. Immediate retry within 5s backoff fails fast without hitting discovery.
    let res2 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/login")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res2.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(discovery_hits.load(Ordering::SeqCst), 1);

    // 3. Backward wall-clock jump (-30s) treats failure backoff as elapsed rather than locking out.
    should_fail.store(false, Ordering::SeqCst);
    clock.advance_secs(-30);
    let res3 = app
        .clone()
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/login")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res3.status(), StatusCode::FOUND);
    assert_eq!(discovery_hits.load(Ordering::SeqCst), 2);

    // 4. Subsequent backward clock jump treats cached metadata as expired and re-fetches.
    clock.advance_secs(-30);
    let res4 = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/login")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res4.status(), StatusCode::FOUND);
    assert_eq!(discovery_hits.load(Ordering::SeqCst), 3);

    handle.abort();
}

#[tokio::test]
async fn per_ip_rate_limit_blocks_single_ip_flood_without_exhausting_pending_flows_for_others() {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};

    use axum::extract::ConnectInfo;
    use dispatch_server::auth::DEFAULT_AUTH_RATE_LIMIT_BURST;

    let clock = TestClock::new(Utc::now());
    let idp = MockOidcProvider::start(clock.clone()).await;
    let (app, _state) = build_test_app(https_env(&idp.issuer), &clock, AuthPolicy::default());

    let attacker_ip = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 10)), 41000);
    let victim_ip = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(198, 51, 100, 20)), 42000);

    // Flood 512 requests from a single attacker IP (matching `MAX_PENDING_FLOWS`):
    // only the burst allowance succeeds; all subsequent requests return 429 immediately.
    let mut allowed_count = 0u32;
    let mut throttled_count = 0u32;
    for i in 0..512u32 {
        let mut req = Request::builder()
            .uri("/api/v1/auth/login")
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(SocketAddr::new(
            attacker_ip.ip(),
            attacker_ip.port().wrapping_add(i as u16),
        )));
        let res = app.clone().oneshot(req).await.unwrap();
        match res.status() {
            StatusCode::FOUND => allowed_count += 1,
            StatusCode::TOO_MANY_REQUESTS => {
                assert!(res.headers().get(header::RETRY_AFTER).is_some());
                throttled_count += 1;
            }
            other => panic!("unexpected status during flood at iter {i}: {other}"),
        }
    }

    assert_eq!(allowed_count, DEFAULT_AUTH_RATE_LIMIT_BURST);
    assert_eq!(throttled_count, 512 - DEFAULT_AUTH_RATE_LIMIT_BURST);

    // Legitimate user from another IP is NOT throttled and PendingFlowStore is NOT exhausted.
    let mut victim_req = Request::builder()
        .uri("/api/v1/auth/login")
        .body(Body::empty())
        .unwrap();
    victim_req.extensions_mut().insert(ConnectInfo(victim_ip));
    let victim_res = app.clone().oneshot(victim_req).await.unwrap();
    assert_eq!(victim_res.status(), StatusCode::FOUND);

    // Desktop start + exchange endpoints are also rate-limited cleanly even without ConnectInfo.
    for _ in 0..DEFAULT_AUTH_RATE_LIMIT_BURST {
        let res = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/api/v1/auth/desktop/start")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(res.status(), StatusCode::OK);
    }
    let throttled_desktop_start = app
        .clone()
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/desktop/start")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        throttled_desktop_start.status(),
        StatusCode::TOO_MANY_REQUESTS
    );

    let throttled_desktop_exchange = app
        .oneshot(
            Request::builder()
                .method(Method::POST)
                .uri("/api/v1/auth/desktop/exchange")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(
                    json!({
                        "code": "c",
                        "state": "s",
                        "flow_verifier": "v"
                    })
                    .to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        throttled_desktop_exchange.status(),
        StatusCode::TOO_MANY_REQUESTS
    );
}

#[tokio::test]
async fn real_tcp_connect_info_separates_rate_limit_buckets_by_peer_ip() {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::time::Duration;

    use dispatch_server::auth::AuthRateLimiter;
    use tokio::net::TcpListener;
    use tokio::sync::watch;

    let clock = TestClock::new(Utc::now());
    let idp = MockOidcProvider::start(clock.clone()).await;

    let config = Arc::new(ServerConfig::from_map(&https_env(&idp.issuer)).expect("valid config"));
    let burst = 3u32;
    let auth = AuthService::new(
        Arc::clone(&config),
        Arc::new(InMemorySessionStore::new()),
        Arc::new(InMemoryWorkerTokenStore::new()),
        AuthPolicy::default(),
        clock.as_clock(),
    )
    .with_rate_limiter(Arc::new(AuthRateLimiter::with_config(
        burst,
        Duration::from_secs(60),
        64,
    )));
    let state = AppState::with_auth(config, auth);
    let app = build_router(state).expect("valid router");

    let listener_v4 = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind 127.0.0.1:0");
    let addr_v4 = listener_v4.local_addr().expect("local_addr");
    let url_a = format!("http://{addr_v4}/api/v1/auth/login");

    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let app_for_v4 = app.clone();
    let server_v4 = tokio::spawn(async move {
        let _ = axum::serve(
            listener_v4,
            app_for_v4.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(async move {
            while !*shutdown_rx.borrow() {
                if shutdown_rx.changed().await.is_err() {
                    break;
                }
            }
        })
        .await;
    });

    let client_a = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .local_address(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)))
        .timeout(Duration::from_secs(5))
        .build()
        .expect("build client_a");

    // Prefer a second IPv4 loopback address (`127.0.0.2`) against the exact same listener; if the
    // OS does not route `127.0.0.2` (e.g. macOS without a `lo0` alias), serve the same router on
    // `[::1]` so client B still connects from a distinct real TCP peer IP.
    let can_bind_127_0_0_2 = tokio::net::TcpSocket::new_v4()
        .and_then(|sock| sock.bind(SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2)), 0)))
        .is_ok();

    let (client_b, url_b, server_v6) = if can_bind_127_0_0_2 {
        let client_b = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .local_address(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 2)))
            .timeout(Duration::from_secs(5))
            .build()
            .expect("build client_b");
        (client_b, url_a.clone(), None)
    } else {
        let listener_v6 = TcpListener::bind("[::1]:0").await.expect("bind [::1]:0");
        let addr_v6 = listener_v6.local_addr().expect("v6 local_addr");
        let mut shutdown_rx_v6 = shutdown_tx.subscribe();
        let app_for_v6 = app.clone();
        let server_v6 = tokio::spawn(async move {
            let _ = axum::serve(
                listener_v6,
                app_for_v6.into_make_service_with_connect_info::<SocketAddr>(),
            )
            .with_graceful_shutdown(async move {
                while !*shutdown_rx_v6.borrow() {
                    if shutdown_rx_v6.changed().await.is_err() {
                        break;
                    }
                }
            })
            .await;
        });
        let client_b = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(5))
            .build()
            .expect("build v6 client_b");
        (
            client_b,
            format!("http://{addr_v6}/api/v1/auth/login"),
            Some(server_v6),
        )
    };

    // Exhaust client A's bucket over real TCP.
    for i in 0..burst {
        let res = client_a.get(&url_a).send().await.expect("client_a request");
        assert_eq!(
            res.status(),
            reqwest::StatusCode::FOUND,
            "client_a request {i} should succeed"
        );
    }
    let throttled_a = client_a
        .get(&url_a)
        .send()
        .await
        .expect("client_a throttled request");
    assert_eq!(throttled_a.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);
    assert!(throttled_a.headers().get(header::RETRY_AFTER).is_some());

    // Client B (distinct real TCP peer IP) must still have its full independent burst.
    for i in 0..burst {
        let res = client_b.get(&url_b).send().await.expect("client_b request");
        assert_eq!(
            res.status(),
            reqwest::StatusCode::FOUND,
            "client_b request {i} must not share client_a or Fallback bucket"
        );
    }
    let throttled_b = client_b
        .get(&url_b)
        .send()
        .await
        .expect("client_b throttled request");
    assert_eq!(throttled_b.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);
    assert!(throttled_b.headers().get(header::RETRY_AFTER).is_some());

    // In-process request without ConnectInfo uses `Fallback`, proving live TCP requests used peer
    // IPs rather than sharing `Fallback`.
    let fallback_res = app
        .oneshot(
            Request::builder()
                .uri("/api/v1/auth/login")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(fallback_res.status(), StatusCode::FOUND);

    let _ = shutdown_tx.send(true);
    let _ = server_v4.await;
    if let Some(handle) = server_v6 {
        let _ = handle.await;
    }
}

#[tokio::test]
async fn rate_limit_default_config_and_untrusted_peer_ignore_spoofed_xff() {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::time::Duration;

    use axum::extract::ConnectInfo;
    use dispatch_server::auth::AuthRateLimiter;

    let clock = TestClock::new(Utc::now());
    let idp = MockOidcProvider::start(clock.clone()).await;
    let burst = 3u32;

    // 1. Default config (DISPATCH_TRUSTED_PROXY_IPS unset -> empty): spoofed X-Forwarded-For
    // headers must be completely ignored and all requests share the peer IP bucket.
    let default_config =
        Arc::new(ServerConfig::from_map(&https_env(&idp.issuer)).expect("valid default config"));
    assert!(default_config.trusted_proxy_ips.is_empty());
    let default_auth = AuthService::new(
        Arc::clone(&default_config),
        Arc::new(InMemorySessionStore::new()),
        Arc::new(InMemoryWorkerTokenStore::new()),
        AuthPolicy::default(),
        clock.as_clock(),
    )
    .with_rate_limiter(Arc::new(AuthRateLimiter::with_config(
        burst,
        Duration::from_secs(60),
        64,
    )));
    let default_app =
        build_router(AppState::with_auth(default_config, default_auth)).expect("valid router");

    for i in 0..burst {
        let mut req = Request::builder()
            .uri("/api/v1/auth/login")
            .header("x-forwarded-for", format!("203.0.113.{}", i + 1))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            41000 + i as u16,
        )));
        let res = default_app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::FOUND);
    }

    let mut throttled_default = Request::builder()
        .uri("/api/v1/auth/login")
        .header("x-forwarded-for", "203.0.113.99")
        .body(Body::empty())
        .unwrap();
    throttled_default
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::new(
            IpAddr::V4(Ipv4Addr::LOCALHOST),
            41099,
        )));
    let res = default_app.oneshot(throttled_default).await.unwrap();
    assert_eq!(res.status(), StatusCode::TOO_MANY_REQUESTS);

    // 2. Non-empty trusted proxy allowlist, but peer IP is NOT trusted: spoofed X-Forwarded-For
    // (even attempting to include the trusted proxy IP) is completely ignored.
    let mut env = https_env(&idp.issuer);
    env.insert("DISPATCH_TRUSTED_PROXY_IPS".into(), "10.0.0.1".into());
    let config = Arc::new(ServerConfig::from_map(&env).expect("valid trusted proxy config"));
    let auth = AuthService::new(
        Arc::clone(&config),
        Arc::new(InMemorySessionStore::new()),
        Arc::new(InMemoryWorkerTokenStore::new()),
        AuthPolicy::default(),
        clock.as_clock(),
    )
    .with_rate_limiter(Arc::new(AuthRateLimiter::with_config(
        burst,
        Duration::from_secs(60),
        64,
    )));
    let app = build_router(AppState::with_auth(config, auth)).expect("valid router");

    let untrusted_peer = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 77));
    for i in 0..burst {
        let mut req = Request::builder()
            .uri("/api/v1/auth/login")
            .header("x-forwarded-for", format!("203.0.113.{}, 10.0.0.1", i + 10))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut().insert(ConnectInfo(SocketAddr::new(
            untrusted_peer,
            42000 + i as u16,
        )));
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::FOUND);
    }

    let mut throttled_untrusted = Request::builder()
        .uri("/api/v1/auth/login")
        .header("x-forwarded-for", "203.0.113.200, 10.0.0.1")
        .body(Body::empty())
        .unwrap();
    throttled_untrusted
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::new(untrusted_peer, 42099)));
    let res = app.oneshot(throttled_untrusted).await.unwrap();
    assert_eq!(res.status(), StatusCode::TOO_MANY_REQUESTS);
}

#[tokio::test]
async fn rate_limit_trusted_proxy_single_and_multi_hop_xff_isolates_clients_and_blocks_spoofing() {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::time::Duration;

    use axum::extract::ConnectInfo;
    use dispatch_server::auth::AuthRateLimiter;

    let clock = TestClock::new(Utc::now());
    let idp = MockOidcProvider::start(clock.clone()).await;
    let burst = 3u32;

    let mut env = https_env(&idp.issuer);
    env.insert(
        "DISPATCH_TRUSTED_PROXY_IPS".into(),
        "10.0.0.1, ::ffff:10.0.0.2".into(),
    );
    let config = Arc::new(ServerConfig::from_map(&env).expect("valid trusted proxy config"));
    let auth = AuthService::new(
        Arc::clone(&config),
        Arc::new(InMemorySessionStore::new()),
        Arc::new(InMemoryWorkerTokenStore::new()),
        AuthPolicy::default(),
        clock.as_clock(),
    )
    .with_rate_limiter(Arc::new(AuthRateLimiter::with_config(
        burst,
        Duration::from_secs(60),
        64,
    )));
    let app = build_router(AppState::with_auth(config, auth)).expect("valid router");

    let proxy_1 = IpAddr::V4(Ipv4Addr::new(10, 0, 0, 1));
    let proxy_2_dual_stack: IpAddr = "::ffff:10.0.0.2".parse().unwrap();

    // 1. Single-hop trusted proxy: client A cannot evade its bucket by spoofing leftmost XFF IPs.
    for i in 0..burst {
        let mut req = Request::builder()
            .uri("/api/v1/auth/login")
            .header(
                "x-forwarded-for",
                format!("198.51.100.{}, 203.0.113.10", i + 1),
            )
            .body(Body::empty())
            .unwrap();
        req.extensions_mut()
            .insert(ConnectInfo(SocketAddr::new(proxy_1, 43000 + i as u16)));
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::FOUND);
    }

    let mut client_a_throttled = Request::builder()
        .uri("/api/v1/auth/login")
        .header("x-forwarded-for", "198.51.100.250, 203.0.113.10")
        .body(Body::empty())
        .unwrap();
    client_a_throttled
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::new(proxy_1, 43099)));
    assert_eq!(
        app.clone()
            .oneshot(client_a_throttled)
            .await
            .unwrap()
            .status(),
        StatusCode::TOO_MANY_REQUESTS
    );

    // Distinct client B behind the exact same trusted proxy keeps its full independent burst.
    for i in 0..burst {
        let mut req = Request::builder()
            .uri("/api/v1/auth/login")
            .header("x-forwarded-for", "203.0.113.20")
            .body(Body::empty())
            .unwrap();
        req.extensions_mut()
            .insert(ConnectInfo(SocketAddr::new(proxy_1, 43100 + i as u16)));
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::FOUND);
    }
    let mut client_b_throttled = Request::builder()
        .uri("/api/v1/auth/login")
        .header("x-forwarded-for", "203.0.113.20")
        .body(Body::empty())
        .unwrap();
    client_b_throttled
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::new(proxy_1, 43199)));
    assert_eq!(
        app.clone()
            .oneshot(client_b_throttled)
            .await
            .unwrap()
            .status(),
        StatusCode::TOO_MANY_REQUESTS
    );

    // 2. Multi-hop trusted proxy chain (10.0.0.1 -> ::ffff:10.0.0.2): mixing comma-separated and
    // multiple X-Forwarded-For headers resolves the right-most untrusted client IP consistently
    // while ignoring client-prepended spoofed leftmost IPs.
    for i in 0..burst {
        let mut builder = Request::builder().uri("/api/v1/auth/login");
        if i % 2 == 0 {
            builder = builder.header(
                "x-forwarded-for",
                format!("198.51.100.{}, 203.0.113.30, 10.0.0.1", i + 50),
            );
        } else {
            builder = builder
                .header(
                    "x-forwarded-for",
                    format!("198.51.100.{}, 203.0.113.30", i + 50),
                )
                .header("x-forwarded-for", "::ffff:10.0.0.1");
        }
        let mut req = builder.body(Body::empty()).unwrap();
        req.extensions_mut().insert(ConnectInfo(SocketAddr::new(
            proxy_2_dual_stack,
            44000 + i as u16,
        )));
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::FOUND);
    }

    let mut client_c_throttled = Request::builder()
        .uri("/api/v1/auth/login")
        .header("x-forwarded-for", "198.51.100.254, 203.0.113.30")
        .header("x-forwarded-for", "10.0.0.1")
        .body(Body::empty())
        .unwrap();
    client_c_throttled
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::new(proxy_2_dual_stack, 44099)));
    assert_eq!(
        app.clone()
            .oneshot(client_c_throttled)
            .await
            .unwrap()
            .status(),
        StatusCode::TOO_MANY_REQUESTS
    );

    // Distinct client D behind the same multi-hop proxy chain is unaffected.
    let mut client_d = Request::builder()
        .uri("/api/v1/auth/login")
        .header("x-forwarded-for", "203.0.113.40, 10.0.0.1")
        .body(Body::empty())
        .unwrap();
    client_d
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::new(proxy_2_dual_stack, 44100)));
    assert_eq!(
        app.clone().oneshot(client_d).await.unwrap().status(),
        StatusCode::FOUND
    );

    // 3. IPv6 clients behind a trusted proxy share a /64 bucket across IIDs while other /64s
    // remain isolated.
    for i in 0..burst {
        let mut req = Request::builder()
            .uri("/api/v1/auth/login")
            .header("x-forwarded-for", format!("2001:db8:cafe:1::{:x}", i + 1))
            .body(Body::empty())
            .unwrap();
        req.extensions_mut()
            .insert(ConnectInfo(SocketAddr::new(proxy_1, 45000 + i as u16)));
        assert_eq!(
            app.clone().oneshot(req).await.unwrap().status(),
            StatusCode::FOUND
        );
    }
    let mut v6_same_64_throttled = Request::builder()
        .uri("/api/v1/auth/login")
        .header("x-forwarded-for", "2001:db8:cafe:1:dead:beef::9")
        .body(Body::empty())
        .unwrap();
    v6_same_64_throttled
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::new(proxy_1, 45099)));
    assert_eq!(
        app.clone()
            .oneshot(v6_same_64_throttled)
            .await
            .unwrap()
            .status(),
        StatusCode::TOO_MANY_REQUESTS
    );

    let mut v6_other_64 = Request::builder()
        .uri("/api/v1/auth/login")
        .header("x-forwarded-for", "2001:db8:cafe:2::1")
        .body(Body::empty())
        .unwrap();
    v6_other_64
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::new(proxy_1, 45100)));
    assert_eq!(
        app.oneshot(v6_other_64).await.unwrap().status(),
        StatusCode::FOUND
    );
}

#[tokio::test]
async fn real_tcp_trusted_proxy_extracts_rightmost_untrusted_xff_client_ip() {
    use std::net::SocketAddr;
    use std::time::Duration;

    use dispatch_server::auth::AuthRateLimiter;
    use tokio::net::TcpListener;
    use tokio::sync::watch;

    let clock = TestClock::new(Utc::now());
    let idp = MockOidcProvider::start(clock.clone()).await;
    let burst = 2u32;

    let mut env = https_env(&idp.issuer);
    env.insert("DISPATCH_TRUSTED_PROXY_IPS".into(), "127.0.0.1".into());
    let config = Arc::new(ServerConfig::from_map(&env).expect("valid config"));
    let auth = AuthService::new(
        Arc::clone(&config),
        Arc::new(InMemorySessionStore::new()),
        Arc::new(InMemoryWorkerTokenStore::new()),
        AuthPolicy::default(),
        clock.as_clock(),
    )
    .with_rate_limiter(Arc::new(AuthRateLimiter::with_config(
        burst,
        Duration::from_secs(60),
        64,
    )));
    let app = build_router(AppState::with_auth(config, auth)).expect("valid router");

    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind 127.0.0.1:0");
    let addr = listener.local_addr().expect("local_addr");
    let url = format!("http://{addr}/api/v1/auth/login");

    let (shutdown_tx, mut shutdown_rx) = watch::channel(false);
    let server = tokio::spawn(async move {
        let _ = axum::serve(
            listener,
            app.into_make_service_with_connect_info::<SocketAddr>(),
        )
        .with_graceful_shutdown(async move {
            while !*shutdown_rx.borrow() {
                if shutdown_rx.changed().await.is_err() {
                    break;
                }
            }
        })
        .await;
    });

    let proxy_client = reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(Duration::from_secs(5))
        .build()
        .expect("build proxy_client");

    // Exhaust client 203.0.113.50 over real TCP from trusted proxy 127.0.0.1 while rotating
    // client-spoofed leftmost X-Forwarded-For entries.
    for i in 0..burst {
        let res = proxy_client
            .get(&url)
            .header(
                "x-forwarded-for",
                format!("198.51.100.{}, 203.0.113.50", i + 1),
            )
            .send()
            .await
            .expect("proxied client request");
        assert_eq!(res.status(), reqwest::StatusCode::FOUND);
    }

    let throttled = proxy_client
        .get(&url)
        .header("x-forwarded-for", "198.51.100.99, 203.0.113.50")
        .send()
        .await
        .expect("throttled proxied request");
    assert_eq!(throttled.status(), reqwest::StatusCode::TOO_MANY_REQUESTS);

    // Distinct forwarded client over the same trusted proxy TCP peer succeeds immediately.
    let other_client = proxy_client
        .get(&url)
        .header("x-forwarded-for", "203.0.113.51")
        .send()
        .await
        .expect("other client proxied request");
    assert_eq!(other_client.status(), reqwest::StatusCode::FOUND);

    let _ = shutdown_tx.send(true);
    let _ = server.await;
}

#[tokio::test]
async fn rate_limit_throttles_auth_callback_get_and_head_per_client_ip() {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::time::Duration;

    use axum::extract::ConnectInfo;
    use dispatch_server::auth::AuthRateLimiter;

    let clock = TestClock::new(Utc::now());
    let idp = MockOidcProvider::start(clock.clone()).await;
    let burst = 2u32;

    let config = Arc::new(ServerConfig::from_map(&https_env(&idp.issuer)).expect("valid config"));
    let auth = AuthService::new(
        Arc::clone(&config),
        Arc::new(InMemorySessionStore::new()),
        Arc::new(InMemoryWorkerTokenStore::new()),
        AuthPolicy::default(),
        clock.as_clock(),
    )
    .with_rate_limiter(Arc::new(AuthRateLimiter::with_config(
        burst,
        Duration::from_secs(60),
        64,
    )));
    let app = build_router(AppState::with_auth(config, auth)).expect("valid router");

    let attacker_ip = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 44));
    let other_ip = IpAddr::V4(Ipv4Addr::new(198, 51, 100, 45));

    // Exhaust burst with GET /api/v1/auth/callback requests (unknown state returns 400 before
    // rate-limit exhaustion).
    for i in 0..burst {
        let mut req = Request::builder()
            .method(Method::GET)
            .uri("/api/v1/auth/callback?code=fake&state=unknown")
            .body(Body::empty())
            .unwrap();
        req.extensions_mut()
            .insert(ConnectInfo(SocketAddr::new(attacker_ip, 46000 + i as u16)));
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::BAD_REQUEST);
    }

    // Subsequent GET and HEAD requests to /api/v1/auth/callback from the same IP return 429.
    for method in [Method::GET, Method::HEAD] {
        let mut req = Request::builder()
            .method(method)
            .uri("/api/v1/auth/callback?code=fake&state=unknown")
            .body(Body::empty())
            .unwrap();
        req.extensions_mut()
            .insert(ConnectInfo(SocketAddr::new(attacker_ip, 46099)));
        let res = app.clone().oneshot(req).await.unwrap();
        assert_eq!(res.status(), StatusCode::TOO_MANY_REQUESTS);
        assert!(res.headers().get(header::RETRY_AFTER).is_some());
    }

    // A distinct client IP is still permitted to reach the callback handler.
    let mut other_req = Request::builder()
        .method(Method::GET)
        .uri("/api/v1/auth/callback?code=fake&state=unknown")
        .body(Body::empty())
        .unwrap();
    other_req
        .extensions_mut()
        .insert(ConnectInfo(SocketAddr::new(other_ip, 46100)));
    let other_res = app.oneshot(other_req).await.unwrap();
    assert_eq!(other_res.status(), StatusCode::BAD_REQUEST);
}
