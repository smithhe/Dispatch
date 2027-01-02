//! Owner OIDC + PKCE authentication and revocable worker bearer-token authentication.

pub mod crypto;
pub mod extractors;
pub mod handlers;
pub mod oidc;
pub mod rate_limit;
pub mod session;
pub mod worker;

use std::fmt;
use std::sync::Arc;

use axum::Json;
use axum::http::header::{CACHE_CONTROL, PRAGMA, WWW_AUTHENTICATE};
use axum::http::{HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use cookie::time::Duration as CookieDuration;
use cookie::{Cookie, SameSite};
use dispatch_core::config::canonicalize_strict_origin;
use dispatch_core::{AgentId, CredentialId, OrgId, RoomId, RoomTurnId, ServerConfig};
use serde::Serialize;
use thiserror::Error;
use url::{Host, Url};
use utoipa::ToSchema;

pub use crypto::{CryptoError, SecretCipher, SecretToken};
pub use extractors::{OwnerPrincipal, WorkerPrincipal};
pub use oidc::{MAX_PENDING_FLOWS, OidcAuthenticator, OidcFailure, VerifiedIdentity};
pub use rate_limit::{
    AuthRateLimiter, DEFAULT_AUTH_RATE_LIMIT_BURST, DEFAULT_AUTH_RATE_LIMIT_REFILL_INTERVAL,
    RateLimitClientKey, TrustedProxySet,
};
pub use session::{AuthStoreError, InMemorySessionStore, OwnerSession, SessionKind, SessionStore};
pub use worker::{
    InMemoryWorkerTokenStore, IssuedWorkerToken, WorkerTokenRecord, WorkerTokenStore,
};

use crypto::{
    DESKTOP_FLOW_VERIFIER_PREFIX, NATIVE_OWNER_TOKEN_PREFIX, OIDC_TX_COOKIE_PREFIX,
    WEB_SESSION_TOKEN_PREFIX, WORKER_TOKEN_PREFIX, constant_time_eq_digest,
    derive_session_csrf_token, generate_public_id, generate_secret_token, hash_csrf_token,
    hash_desktop_flow_verifier, hash_native_owner_token, hash_oidc_tx_cookie,
    hash_web_session_token, hash_worker_token,
};
use oidc::{PendingAuthFlow, PendingFlowBinding, PendingFlowStore, is_loopback_url};

pub const SESSION_COOKIE_NAME: &str = "dispatch_session";
pub const CSRF_COOKIE_NAME: &str = "dispatch_csrf";
pub const OIDC_TX_COOKIE_NAME: &str = "dispatch_oidc_tx";
pub const CSRF_HEADER_NAME: &str = "x-dispatch-csrf";

/// Injectable UTC clock for deterministic expiration testing.
pub type Clock = Arc<dyn Fn() -> DateTime<Utc> + Send + Sync>;

pub fn system_clock() -> Clock {
    Arc::new(Utc::now)
}

/// Lifetime and capacity bounds for sessions, pending OIDC transactions, and worker tokens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuthPolicy {
    pub pending_flow_ttl_secs: i64,
    pub max_pending_flows: usize,
    pub web_session_ttl_secs: i64,
    pub native_session_ttl_secs: i64,
    pub default_worker_token_ttl_secs: i64,
    pub max_worker_token_ttl_secs: i64,
}

impl Default for AuthPolicy {
    fn default() -> Self {
        Self {
            pending_flow_ttl_secs: 600,                // 10 minutes
            max_pending_flows: MAX_PENDING_FLOWS,      // 512 active flows
            web_session_ttl_secs: 12 * 3600,           // 12 hours
            native_session_ttl_secs: 24 * 3600,        // 24 hours
            default_worker_token_ttl_secs: 24 * 3600,  // 24 hours
            max_worker_token_ttl_secs: 30 * 24 * 3600, // 30 days
        }
    }
}

/// Derived cookie security posture based strictly on configured URLs (never spoofable headers).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CookieSecurityPolicy {
    /// HTTPS deployment — always sets the `Secure` attribute.
    Secure,
    /// Loopback HTTP local development (`localhost`, `127.0.0.1`, `::1`) — omits `Secure`.
    LocalDevHttp,
    /// Non-loopback plaintext HTTP or unrecognized scheme — fails closed on cookie issuance.
    InsecureNonLoopbackHttp,
}

impl CookieSecurityPolicy {
    pub fn from_server_config(config: &ServerConfig) -> Self {
        let Ok(public_url) = Url::parse(&config.public_url) else {
            return Self::InsecureNonLoopbackHttp;
        };
        let Ok(redirect_url) = Url::parse(&config.oidc.redirect_uri) else {
            return Self::InsecureNonLoopbackHttp;
        };

        match (public_url.scheme(), redirect_url.scheme()) {
            ("https", "https") => Self::Secure,
            ("https", "http") if is_loopback_url(&redirect_url) => Self::Secure,
            ("http", "https") if is_loopback_url(&public_url) => Self::Secure,
            ("http", "http") if is_loopback_url(&public_url) && is_loopback_url(&redirect_url) => {
                Self::LocalDevHttp
            }
            _ => Self::InsecureNonLoopbackHttp,
        }
    }

    /// Fails closed to `true` unless the deployment is explicitly verified as loopback HTTP dev.
    pub const fn secure_flag(self) -> bool {
        !matches!(self, Self::LocalDevHttp)
    }
}

/// Secret-free HTTP authentication and authorization errors.
#[derive(Debug, Error)]
pub enum AuthError {
    #[error("authentication required")]
    Unauthorized,
    #[error("CSRF verification failed")]
    CsrfRejected,
    #[error("subject is not authorized for this Dispatch instance")]
    ForbiddenSubject,
    #[error("OIDC authentication is not configured or missing OIDC_ALLOWED_SUBJECT")]
    AuthUnavailable,
    #[error("insecure non-localhost HTTP deployment cannot perform OIDC auth flows")]
    InsecureDeployment,
    #[error("too many pending authentication flows")]
    TooManyRequests,
    #[error("invalid or expired OIDC callback parameters")]
    InvalidCallback,
    #[error("OIDC identity verification failed")]
    OidcFailed,
    #[error("invalid request parameters")]
    BadRequest,
    #[error("internal authentication error")]
    Internal,
}

/// Standard secret-free JSON error payload returned by Dispatch API endpoints.
#[derive(Debug, Serialize, ToSchema)]
pub struct ErrorResponse {
    /// Stable machine-readable error code (e.g. `unauthorized`, `csrf_rejected`, `bad_request`).
    pub error: &'static str,
    /// Human-readable diagnostic message without secret material.
    pub message: &'static str,
}

impl IntoResponse for AuthError {
    fn into_response(self) -> Response {
        let (status, code, message, include_www_authenticate) = match self {
            Self::Unauthorized => (
                StatusCode::UNAUTHORIZED,
                "unauthorized",
                "Authentication is required.",
                true,
            ),
            Self::CsrfRejected => (
                StatusCode::FORBIDDEN,
                "csrf_rejected",
                "Cross-site request validation failed.",
                false,
            ),
            Self::ForbiddenSubject => (
                StatusCode::FORBIDDEN,
                "forbidden_subject",
                "Authenticated subject is not permitted for this Dispatch instance.",
                false,
            ),
            Self::AuthUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                "auth_unavailable",
                "OIDC owner authentication is not configured.",
                false,
            ),
            Self::InsecureDeployment => (
                StatusCode::SERVICE_UNAVAILABLE,
                "insecure_deployment",
                "OIDC authentication requires HTTPS outside localhost development.",
                false,
            ),
            Self::TooManyRequests => (
                StatusCode::TOO_MANY_REQUESTS,
                "too_many_requests",
                "Too many authentication flows are currently in progress; retry shortly.",
                false,
            ),
            Self::InvalidCallback => (
                StatusCode::BAD_REQUEST,
                "invalid_callback",
                "Invalid or expired authentication flow.",
                false,
            ),
            Self::OidcFailed => (
                StatusCode::UNAUTHORIZED,
                "oidc_failed",
                "OIDC authentication could not be verified.",
                false,
            ),
            Self::BadRequest => (
                StatusCode::BAD_REQUEST,
                "bad_request",
                "Invalid authentication request parameters.",
                false,
            ),
            Self::Internal => (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal_error",
                "Internal authentication error.",
                false,
            ),
        };

        let mut response = (
            status,
            Json(ErrorResponse {
                error: code,
                message,
            }),
        )
            .into_response();
        let headers = response.headers_mut();
        headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
        headers.insert(PRAGMA, HeaderValue::from_static("no-cache"));
        if include_www_authenticate {
            headers.insert(WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        response
    }
}

impl From<OidcFailure> for AuthError {
    fn from(value: OidcFailure) -> Self {
        match value {
            OidcFailure::NotConfigured | OidcFailure::MissingAllowedSubject => {
                Self::AuthUnavailable
            }
            OidcFailure::ForbiddenSubject => Self::ForbiddenSubject,
            OidcFailure::InvalidConfig(_)
            | OidcFailure::DiscoveryFailed
            | OidcFailure::InsecureDiscoveredEndpoint => Self::AuthUnavailable,
            OidcFailure::TokenExchangeFailed
            | OidcFailure::MissingIdToken
            | OidcFailure::InvalidIdToken(_) => Self::OidcFailed,
        }
    }
}

/// Output of [`AuthService::start_web_login`].
pub struct StartedWebLogin {
    pub authorization_url: Url,
    pub tx_cookie: SecretToken,
}

/// Output of [`AuthService::complete_web_callback`].
pub struct IssuedWebSession {
    pub session: OwnerSession,
    pub session_token: SecretToken,
    pub csrf_token: SecretToken,
}

/// Output of [`AuthService::start_desktop_login`].
pub struct StartedDesktopLogin {
    pub authorization_url: Url,
    pub state: String,
    pub flow_verifier: SecretToken,
    pub expires_at: DateTime<Utc>,
}

/// Output of [`AuthService::complete_desktop_exchange`].
pub struct IssuedNativeSession {
    pub session: OwnerSession,
    pub bearer_token: SecretToken,
}

/// Central authentication coordinator shared via [`crate::AppState`].
#[derive(Clone)]
pub struct AuthService {
    config: Arc<ServerConfig>,
    policy: AuthPolicy,
    cookie_security: CookieSecurityPolicy,
    oidc: OidcAuthenticator,
    pending_flows: Arc<PendingFlowStore>,
    rate_limiter: Arc<AuthRateLimiter>,
    sessions: Arc<dyn SessionStore>,
    worker_tokens: Arc<dyn WorkerTokenStore>,
    clock: Clock,
}

impl fmt::Debug for AuthService {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("AuthService")
            .field("policy", &self.policy)
            .field("cookie_security", &self.cookie_security)
            .field("oidc", &self.oidc)
            .finish_non_exhaustive()
    }
}

enum WorkerTokenScope {
    Comms(RoomId, RoomTurnId),
    Chat(dispatch_core::ChatSessionId, dispatch_core::ChatTurnId),
}

impl AuthService {
    /// Creates an [`AuthService`] backed by in-memory stores and the system UTC clock.
    pub fn in_memory(config: Arc<ServerConfig>) -> Self {
        Self::new(
            config,
            Arc::new(InMemorySessionStore::new()),
            Arc::new(InMemoryWorkerTokenStore::new()),
            AuthPolicy::default(),
            system_clock(),
        )
    }

    /// Creates an [`AuthService`] with custom stores, lifetime policy, and clock (for SQLx or tests).
    pub fn new(
        config: Arc<ServerConfig>,
        sessions: Arc<dyn SessionStore>,
        worker_tokens: Arc<dyn WorkerTokenStore>,
        policy: AuthPolicy,
        clock: Clock,
    ) -> Self {
        let cookie_security = CookieSecurityPolicy::from_server_config(&config);
        let oidc = OidcAuthenticator::new(Arc::new(config.oidc.clone()), Arc::clone(&clock))
            .expect("rustls reqwest HTTP client must construct");
        Self {
            config,
            policy,
            cookie_security,
            oidc,
            pending_flows: Arc::new(PendingFlowStore::with_capacity(policy.max_pending_flows)),
            rate_limiter: Arc::new(AuthRateLimiter::new()),
            sessions,
            worker_tokens,
            clock,
        }
    }

    pub fn cookie_security(&self) -> CookieSecurityPolicy {
        self.cookie_security
    }

    pub fn rate_limiter(&self) -> &Arc<AuthRateLimiter> {
        &self.rate_limiter
    }

    pub fn with_rate_limiter(mut self, rate_limiter: Arc<AuthRateLimiter>) -> Self {
        self.rate_limiter = rate_limiter;
        self
    }

    pub fn sessions(&self) -> &Arc<dyn SessionStore> {
        &self.sessions
    }

    pub fn worker_tokens(&self) -> &Arc<dyn WorkerTokenStore> {
        &self.worker_tokens
    }

    fn ensure_deployment_transport_safe(&self) -> Result<(), AuthError> {
        if matches!(
            self.cookie_security,
            CookieSecurityPolicy::InsecureNonLoopbackHttp
        ) {
            return Err(AuthError::InsecureDeployment);
        }
        Ok(())
    }

    /// Returns the canonical origin allowlist accepted by cookie CSRF checks:
    /// configured `DISPATCH_WEB_ORIGIN` entries plus the canonicalized `DISPATCH_PUBLIC_URL`
    /// origin. Under [`CookieSecurityPolicy::Secure`], plaintext `http://` origins are excluded.
    pub(crate) fn allowed_csrf_origins(&self) -> Vec<String> {
        if matches!(
            self.cookie_security,
            CookieSecurityPolicy::InsecureNonLoopbackHttp
        ) {
            return Vec::new();
        }
        let require_https = matches!(self.cookie_security, CookieSecurityPolicy::Secure);
        let mut origins = Vec::with_capacity(self.config.web_origins.len() + 1);
        let mut push_if_allowed = |origin: String| {
            if require_https && origin.starts_with("http://") {
                return;
            }
            if !origins.contains(&origin) {
                origins.push(origin);
            }
        };

        for configured in &self.config.web_origins {
            if let Some(canonical) = canonicalize_strict_origin(configured) {
                push_if_allowed(canonical);
            }
        }
        if let Some(public_origin) = extract_origin(&self.config.public_url) {
            push_if_allowed(public_origin);
        }
        origins
    }

    /// Initiates a browser OIDC + PKCE (S256) flow targeting `OIDC_REDIRECT_URI`.
    pub async fn start_web_login(&self) -> Result<StartedWebLogin, AuthError> {
        self.ensure_deployment_transport_safe()?;

        let now = (self.clock)();
        self.pending_flows
            .ensure_capacity(true, now)
            .await
            .map_err(|_| AuthError::TooManyRequests)?;

        let started = self.oidc.start_flow(&self.config.oidc.redirect_uri).await?;
        let tx_cookie =
            generate_secret_token(OIDC_TX_COOKIE_PREFIX, 32).map_err(|_| AuthError::Internal)?;
        let tx_cookie_hash = hash_oidc_tx_cookie(tx_cookie.expose());

        let now = (self.clock)();
        let expires_at = now + ChronoDuration::seconds(self.policy.pending_flow_ttl_secs);

        self.pending_flows
            .insert(
                started.state.secret(),
                PendingAuthFlow {
                    binding: PendingFlowBinding::Web { tx_cookie_hash },
                    pkce_verifier: started.pkce_verifier,
                    nonce: started.nonce,
                    redirect_uri: self.config.oidc.redirect_uri.clone(),
                    created_at: now,
                    expires_at,
                },
                now,
            )
            .await
            .map_err(|_| AuthError::TooManyRequests)?;

        Ok(StartedWebLogin {
            authorization_url: started.authorization_url,
            tx_cookie,
        })
    }

    /// Completes a browser OIDC + PKCE callback, verifying `state`, login-binding cookie,
    /// PKCE exchange, ID token signature/claims/`nonce`/`OIDC_ALLOWED_SUBJECT`, and issuing
    /// a server-side session.
    pub async fn complete_web_callback(
        &self,
        code: &str,
        state: &str,
        tx_cookie: &str,
    ) -> Result<IssuedWebSession, AuthError> {
        self.ensure_deployment_transport_safe()?;

        let now = (self.clock)();
        let pending = self
            .pending_flows
            .take_web_if_bound(state, tx_cookie, now)
            .await
            .ok_or(AuthError::InvalidCallback)?;

        let identity = self
            .oidc
            .exchange_code_and_verify(
                code.to_string(),
                pending.pkce_verifier,
                pending.nonce,
                &pending.redirect_uri,
            )
            .await?;

        self.create_web_session(identity).await
    }

    /// Initiates a native Tauri/Android system-browser PKCE flow targeting `OIDC_DESKTOP_REDIRECT_URI`.
    pub async fn start_desktop_login(&self) -> Result<StartedDesktopLogin, AuthError> {
        self.ensure_deployment_transport_safe()?;

        let now = (self.clock)();
        self.pending_flows
            .ensure_capacity(false, now)
            .await
            .map_err(|_| AuthError::TooManyRequests)?;

        let started = self
            .oidc
            .start_flow(&self.config.oidc.desktop_redirect_uri)
            .await?;
        let flow_verifier = generate_secret_token(DESKTOP_FLOW_VERIFIER_PREFIX, 32)
            .map_err(|_| AuthError::Internal)?;
        let flow_verifier_hash = hash_desktop_flow_verifier(flow_verifier.expose());

        let now = (self.clock)();
        let expires_at = now + ChronoDuration::seconds(self.policy.pending_flow_ttl_secs);
        let state_str = started.state.secret().to_string();

        self.pending_flows
            .insert(
                &state_str,
                PendingAuthFlow {
                    binding: PendingFlowBinding::Desktop { flow_verifier_hash },
                    pkce_verifier: started.pkce_verifier,
                    nonce: started.nonce,
                    redirect_uri: self.config.oidc.desktop_redirect_uri.clone(),
                    created_at: now,
                    expires_at,
                },
                now,
            )
            .await
            .map_err(|_| AuthError::TooManyRequests)?;

        Ok(StartedDesktopLogin {
            authorization_url: started.authorization_url,
            state: state_str,
            flow_verifier,
            expires_at,
        })
    }

    /// Completes a native/desktop PKCE code exchange and issues a revocable owner bearer token.
    pub async fn complete_desktop_exchange(
        &self,
        code: &str,
        state: &str,
        flow_verifier: &str,
    ) -> Result<IssuedNativeSession, AuthError> {
        self.ensure_deployment_transport_safe()?;

        let now = (self.clock)();
        let pending = self
            .pending_flows
            .take_desktop_if_bound(state, flow_verifier, now)
            .await
            .ok_or(AuthError::InvalidCallback)?;

        let identity = self
            .oidc
            .exchange_code_and_verify(
                code.to_string(),
                pending.pkce_verifier,
                pending.nonce,
                &pending.redirect_uri,
            )
            .await?;

        self.create_native_session(identity).await
    }

    /// Discards a pending web flow only when `tx_cookie` matches its stored web-binding digest.
    pub async fn discard_bound_web_state(&self, state: &str, tx_cookie: &str) -> bool {
        self.pending_flows
            .discard_web_if_bound(state, tx_cookie)
            .await
    }

    /// Returns the stable, session-bound CSRF token for an active `WebCookie` owner session
    /// without mutating session state (safe and idempotent across concurrent tabs and
    /// split-host same-site deployments).
    pub async fn web_csrf_token_for_cookie(
        &self,
        raw_session_cookie: &str,
    ) -> Result<SecretToken, AuthError> {
        let session = self
            .authenticate_web_session_cookie(raw_session_cookie)
            .await?;
        let expected_hash = session.csrf_token_hash().ok_or(AuthError::Unauthorized)?;
        let csrf_token = derive_session_csrf_token(&session.session_id, raw_session_cookie);
        let candidate_hash = hash_csrf_token(csrf_token.expose());
        if !constant_time_eq_digest(expected_hash, &candidate_hash) {
            return Err(AuthError::Unauthorized);
        }
        Ok(csrf_token)
    }

    async fn create_web_session(
        &self,
        identity: VerifiedIdentity,
    ) -> Result<IssuedWebSession, AuthError> {
        let now = (self.clock)();
        let expires_at = now + ChronoDuration::seconds(self.policy.web_session_ttl_secs);
        let session_id = generate_public_id("sess_", 16).map_err(|_| AuthError::Internal)?;
        let session_token =
            generate_secret_token(WEB_SESSION_TOKEN_PREFIX, 32).map_err(|_| AuthError::Internal)?;
        let csrf_token = derive_session_csrf_token(&session_id, session_token.expose());

        let session = OwnerSession::new(
            session_id,
            hash_web_session_token(session_token.expose()),
            SessionKind::WebCookie,
            identity.subject,
            identity.email,
            identity.name,
            Some(hash_csrf_token(csrf_token.expose())),
            now,
            expires_at,
        );

        self.sessions
            .create(session.clone())
            .await
            .map_err(|_| AuthError::Internal)?;

        Ok(IssuedWebSession {
            session,
            session_token,
            csrf_token,
        })
    }

    async fn create_native_session(
        &self,
        identity: VerifiedIdentity,
    ) -> Result<IssuedNativeSession, AuthError> {
        let now = (self.clock)();
        let expires_at = now + ChronoDuration::seconds(self.policy.native_session_ttl_secs);
        let session_id = generate_public_id("sess_", 16).map_err(|_| AuthError::Internal)?;
        let bearer_token = generate_secret_token(NATIVE_OWNER_TOKEN_PREFIX, 32)
            .map_err(|_| AuthError::Internal)?;

        let session = OwnerSession::new(
            session_id,
            hash_native_owner_token(bearer_token.expose()),
            SessionKind::NativeBearer,
            identity.subject,
            identity.email,
            identity.name,
            None,
            now,
            expires_at,
        );

        self.sessions
            .create(session.clone())
            .await
            .map_err(|_| AuthError::Internal)?;

        Ok(IssuedNativeSession {
            session,
            bearer_token,
        })
    }

    /// Validates a web session cookie against [`SessionStore`] in constant time.
    pub async fn authenticate_web_session_cookie(
        &self,
        raw_cookie: &str,
    ) -> Result<OwnerSession, AuthError> {
        if !raw_cookie.starts_with(WEB_SESSION_TOKEN_PREFIX) {
            return Err(AuthError::Unauthorized);
        }
        let candidate_hash = hash_web_session_token(raw_cookie);
        let session = self
            .sessions
            .find_by_token_hash(SessionKind::WebCookie, &candidate_hash)
            .await
            .map_err(|_| AuthError::Internal)?
            .ok_or(AuthError::Unauthorized)?;

        if !constant_time_eq_digest(session.token_hash(), &candidate_hash) {
            return Err(AuthError::Unauthorized);
        }
        let now = (self.clock)();
        if !session.is_active_at(now) {
            return Err(AuthError::Unauthorized);
        }
        Ok(session)
    }

    /// Validates a native desktop/mobile owner bearer token against [`SessionStore`] in constant time.
    pub async fn authenticate_native_owner_token(
        &self,
        raw_token: &str,
    ) -> Result<OwnerSession, AuthError> {
        if !raw_token.starts_with(NATIVE_OWNER_TOKEN_PREFIX) {
            return Err(AuthError::Unauthorized);
        }
        let candidate_hash = hash_native_owner_token(raw_token);
        let session = self
            .sessions
            .find_by_token_hash(SessionKind::NativeBearer, &candidate_hash)
            .await
            .map_err(|_| AuthError::Internal)?
            .ok_or(AuthError::Unauthorized)?;

        if !constant_time_eq_digest(session.token_hash(), &candidate_hash) {
            return Err(AuthError::Unauthorized);
        }
        let now = (self.clock)();
        if !session.is_active_at(now) {
            return Err(AuthError::Unauthorized);
        }
        Ok(session)
    }

    /// Immediately revokes an owner session by `session_id`.
    pub async fn revoke_owner_session(&self, session_id: &str) -> Result<bool, AuthError> {
        let now = (self.clock)();
        self.sessions
            .revoke(session_id, now)
            .await
            .map_err(|_| AuthError::Internal)
    }

    /// Issues a revocable, high-entropy worker bearer token bound to `(org_id, agent_id)`,
    /// storing only its SHA-256 digest.
    pub async fn issue_worker_token(
        &self,
        org_id: OrgId,
        agent_id: AgentId,
        label: Option<String>,
        ttl_secs: Option<i64>,
    ) -> Result<IssuedWorkerToken, AuthError> {
        self.issue_worker_token_with_scope(org_id, agent_id, label, ttl_secs, None)
            .await
    }

    /// Issues an ephemeral worker bearer token strictly scoped to a single multi-agent comms
    /// `(room_id, turn_id)` turn.
    pub async fn issue_comms_turn_worker_token(
        &self,
        org_id: OrgId,
        agent_id: AgentId,
        room_id: RoomId,
        turn_id: RoomTurnId,
        label: Option<String>,
        ttl_secs: Option<i64>,
    ) -> Result<IssuedWorkerToken, AuthError> {
        self.issue_worker_token_with_scope(
            org_id,
            agent_id,
            label,
            ttl_secs,
            Some(WorkerTokenScope::Comms(room_id, turn_id)),
        )
        .await
    }

    /// Issues an ephemeral worker bearer token strictly bound to a single interactive `/chat`
    /// `(session_id, turn_id)` turn.
    pub async fn issue_chat_turn_worker_token(
        &self,
        org_id: OrgId,
        agent_id: AgentId,
        session_id: dispatch_core::ChatSessionId,
        turn_id: dispatch_core::ChatTurnId,
        label: Option<String>,
        ttl_secs: Option<i64>,
    ) -> Result<IssuedWorkerToken, AuthError> {
        self.issue_worker_token_with_scope(
            org_id,
            agent_id,
            label,
            ttl_secs,
            Some(WorkerTokenScope::Chat(session_id, turn_id)),
        )
        .await
    }

    async fn issue_worker_token_with_scope(
        &self,
        org_id: OrgId,
        agent_id: AgentId,
        label: Option<String>,
        ttl_secs: Option<i64>,
        scope: Option<WorkerTokenScope>,
    ) -> Result<IssuedWorkerToken, AuthError> {
        let ttl = ttl_secs.unwrap_or(self.policy.default_worker_token_ttl_secs);
        if ttl <= 0 || ttl > self.policy.max_worker_token_ttl_secs {
            return Err(AuthError::BadRequest);
        }
        let normalized_label = match label {
            Some(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    None
                } else if trimmed.len() > 128 || trimmed.bytes().any(|b| b.is_ascii_control()) {
                    return Err(AuthError::BadRequest);
                } else {
                    Some(trimmed.to_string())
                }
            }
            None => None,
        };

        let now = (self.clock)();
        let expires_at = now + ChronoDuration::seconds(ttl);
        let raw_id = generate_public_id("wtok_", 16).map_err(|_| AuthError::Internal)?;
        let token_id = CredentialId::new(raw_id).map_err(|_| AuthError::Internal)?;
        let bearer_token =
            generate_secret_token(WORKER_TOKEN_PREFIX, 32).map_err(|_| AuthError::Internal)?;

        let mut record = WorkerTokenRecord::new(
            token_id,
            hash_worker_token(bearer_token.expose()),
            org_id,
            agent_id,
            normalized_label,
            now,
            expires_at,
        );
        match scope {
            Some(WorkerTokenScope::Comms(room_id, turn_id)) => {
                record = record.with_comms_scope(room_id, turn_id);
            }
            Some(WorkerTokenScope::Chat(session_id, turn_id)) => {
                record = record.with_chat_scope(session_id, turn_id);
            }
            None => {}
        }

        self.worker_tokens
            .insert(record.clone())
            .await
            .map_err(|err| match err {
                AuthStoreError::InvalidReference(_) => AuthError::BadRequest,
                AuthStoreError::DuplicateId | AuthStoreError::Storage(_) => AuthError::Internal,
            })?;

        Ok(IssuedWorkerToken {
            record,
            bearer_token,
        })
    }

    /// Validates a worker bearer token against [`WorkerTokenStore`] in constant time.
    pub async fn authenticate_worker_token(
        &self,
        raw_token: &str,
    ) -> Result<WorkerTokenRecord, AuthError> {
        if !raw_token.starts_with(WORKER_TOKEN_PREFIX) {
            return Err(AuthError::Unauthorized);
        }
        let candidate_hash = hash_worker_token(raw_token);
        let record = self
            .worker_tokens
            .find_by_token_hash(&candidate_hash)
            .await
            .map_err(|_| AuthError::Internal)?
            .ok_or(AuthError::Unauthorized)?;

        if !constant_time_eq_digest(record.token_hash(), &candidate_hash) {
            return Err(AuthError::Unauthorized);
        }
        let now = (self.clock)();
        if !record.is_active_at(now) {
            return Err(AuthError::Unauthorized);
        }
        Ok(record)
    }

    /// Immediately revokes a worker bearer token by [`CredentialId`].
    pub async fn revoke_worker_token(&self, token_id: &CredentialId) -> Result<bool, AuthError> {
        let now = (self.clock)();
        self.worker_tokens
            .revoke(token_id, now)
            .await
            .map_err(|_| AuthError::Internal)
    }

    /// Monotonically extends the expiry of an active (non-revoked) worker bearer token to at
    /// least `now + ttl_secs` using this service's clock. Returns `Ok(false)` if the token does
    /// not exist or was already revoked (never reviving a revoked token).
    pub async fn extend_worker_token_expiry(
        &self,
        token_id: &CredentialId,
        ttl_secs: i64,
    ) -> Result<bool, AuthError> {
        if ttl_secs <= 0 || ttl_secs > self.policy.max_worker_token_ttl_secs {
            return Err(AuthError::BadRequest);
        }
        let new_expires_at = (self.clock)() + ChronoDuration::seconds(ttl_secs);
        self.worker_tokens
            .extend_expiry(token_id, new_expires_at)
            .await
            .map_err(|_| AuthError::Internal)
    }

    /// Lists non-secret metadata for all worker bearer tokens bound to `(org_id, agent_id)`.
    pub async fn list_worker_tokens_for_agent(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Vec<WorkerTokenRecord>, AuthError> {
        self.worker_tokens
            .list_for_agent(org_id, agent_id)
            .await
            .map_err(|_| AuthError::Internal)
    }

    /// Atomically validates requested token parameters, revokes all active worker bearer tokens
    /// bound to `(org_id, agent_id)`, and issues a fresh short-lived worker bearer token.
    ///
    /// Returns `(revoked_count, issued_token)` where `issued_token.bearer_token` MUST be returned
    /// once over an authenticated `no-store` response and never logged.
    pub async fn rotate_worker_token_for_agent(
        &self,
        org_id: OrgId,
        agent_id: AgentId,
        label: Option<String>,
        ttl_secs: Option<i64>,
    ) -> Result<(u64, IssuedWorkerToken), AuthError> {
        let ttl = ttl_secs.unwrap_or(self.policy.default_worker_token_ttl_secs);
        if ttl <= 0 || ttl > self.policy.max_worker_token_ttl_secs {
            return Err(AuthError::BadRequest);
        }
        let normalized_label = match label {
            Some(raw) => {
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    None
                } else if trimmed.len() > 128 || trimmed.bytes().any(|b| b.is_ascii_control()) {
                    return Err(AuthError::BadRequest);
                } else {
                    Some(trimmed.to_string())
                }
            }
            None => None,
        };

        let now = (self.clock)();
        let expires_at = now + ChronoDuration::seconds(ttl);
        let raw_id = generate_public_id("wtok_", 16).map_err(|_| AuthError::Internal)?;
        let token_id = CredentialId::new(raw_id).map_err(|_| AuthError::Internal)?;
        let bearer_token =
            generate_secret_token(WORKER_TOKEN_PREFIX, 32).map_err(|_| AuthError::Internal)?;

        let record = WorkerTokenRecord::new(
            token_id,
            hash_worker_token(bearer_token.expose()),
            org_id.clone(),
            agent_id.clone(),
            normalized_label,
            now,
            expires_at,
        );

        let revoked_count = self
            .worker_tokens
            .rotate_for_agent(&org_id, &agent_id, record.clone(), now)
            .await
            .map_err(|err| match err {
                AuthStoreError::InvalidReference(_) => AuthError::BadRequest,
                AuthStoreError::DuplicateId | AuthStoreError::Storage(_) => AuthError::Internal,
            })?;

        Ok((
            revoked_count,
            IssuedWorkerToken {
                record,
                bearer_token,
            },
        ))
    }

    pub(crate) fn post_login_redirect_url(&self) -> Result<String, AuthError> {
        self.ensure_deployment_transport_safe()?;

        match self.cookie_security {
            CookieSecurityPolicy::Secure => {
                if let Some(https_origin) = self
                    .config
                    .web_origins
                    .iter()
                    .filter_map(|origin| canonicalize_strict_origin(origin))
                    .find(|origin| origin.starts_with("https://") && !is_tauri_origin(origin))
                {
                    return Ok(format!("{https_origin}/"));
                }
                if let Some(public_origin) = extract_origin(&self.config.public_url)
                    && public_origin.starts_with("https://")
                    && !is_tauri_origin(&public_origin)
                {
                    return Ok(format!("{public_origin}/"));
                }
                Ok("/".to_string())
            }
            CookieSecurityPolicy::LocalDevHttp => {
                if let Some(browser_origin) = self
                    .config
                    .web_origins
                    .iter()
                    .filter_map(|origin| canonicalize_strict_origin(origin))
                    .find(|origin| {
                        (origin.starts_with("https://") || origin.starts_with("http://"))
                            && !is_tauri_origin(origin)
                    })
                {
                    return Ok(format!("{browser_origin}/"));
                }
                Ok("/".to_string())
            }
            CookieSecurityPolicy::InsecureNonLoopbackHttp => Err(AuthError::InsecureDeployment),
        }
    }

    pub(crate) fn build_oidc_tx_cookie(&self, value: &str) -> Result<String, AuthError> {
        self.ensure_deployment_transport_safe()?;
        let mut builder = Cookie::build((OIDC_TX_COOKIE_NAME, value))
            .path("/api/v1/auth")
            .http_only(true)
            .same_site(SameSite::Lax)
            .max_age(CookieDuration::seconds(self.policy.pending_flow_ttl_secs));
        if self.cookie_security.secure_flag() {
            builder = builder.secure(true);
        }
        Ok(builder.build().to_string())
    }

    pub(crate) fn build_clear_oidc_tx_cookie(&self) -> String {
        let mut builder = Cookie::build((OIDC_TX_COOKIE_NAME, ""))
            .path("/api/v1/auth")
            .http_only(true)
            .same_site(SameSite::Lax)
            .max_age(CookieDuration::ZERO);
        if self.cookie_security.secure_flag() {
            builder = builder.secure(true);
        }
        builder.build().to_string()
    }

    pub(crate) fn build_session_cookie(&self, value: &str) -> Result<String, AuthError> {
        self.ensure_deployment_transport_safe()?;
        let mut builder = Cookie::build((SESSION_COOKIE_NAME, value))
            .path("/")
            .http_only(true)
            .same_site(SameSite::Strict)
            .max_age(CookieDuration::seconds(self.policy.web_session_ttl_secs));
        if self.cookie_security.secure_flag() {
            builder = builder.secure(true);
        }
        Ok(builder.build().to_string())
    }

    pub(crate) fn build_clear_session_cookie(&self) -> String {
        let mut builder = Cookie::build((SESSION_COOKIE_NAME, ""))
            .path("/")
            .http_only(true)
            .same_site(SameSite::Strict)
            .max_age(CookieDuration::ZERO);
        if self.cookie_security.secure_flag() {
            builder = builder.secure(true);
        }
        builder.build().to_string()
    }

    pub(crate) fn build_csrf_cookie(&self, value: &str) -> Result<String, AuthError> {
        self.ensure_deployment_transport_safe()?;
        let mut builder = Cookie::build((CSRF_COOKIE_NAME, value))
            .path("/")
            .http_only(false)
            .same_site(SameSite::Strict)
            .max_age(CookieDuration::seconds(self.policy.web_session_ttl_secs));
        if self.cookie_security.secure_flag() {
            builder = builder.secure(true);
        }
        Ok(builder.build().to_string())
    }

    pub(crate) fn build_clear_csrf_cookie(&self) -> String {
        let mut builder = Cookie::build((CSRF_COOKIE_NAME, ""))
            .path("/")
            .http_only(false)
            .same_site(SameSite::Strict)
            .max_age(CookieDuration::ZERO);
        if self.cookie_security.secure_flag() {
            builder = builder.secure(true);
        }
        builder.build().to_string()
    }
}

fn is_tauri_origin(origin: &str) -> bool {
    let Ok(parsed) = Url::parse(origin) else {
        return false;
    };
    if parsed.scheme() == "tauri" {
        return true;
    }
    matches!(
        parsed.host(),
        Some(Host::Domain(domain))
            if domain
                .strip_suffix('.')
                .unwrap_or(domain)
                .eq_ignore_ascii_case("tauri.localhost")
    )
}

fn extract_origin(raw_url: &str) -> Option<String> {
    let parsed = Url::parse(raw_url).ok()?;
    let scheme = parsed.scheme();
    if !matches!(scheme, "http" | "https") {
        return None;
    }
    let host = parsed.host_str()?;
    let origin = match parsed.port() {
        Some(port) => format!("{scheme}://{host}:{port}"),
        None => format!("{scheme}://{host}"),
    };
    canonicalize_strict_origin(&origin)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[test]
    fn cookie_security_policy_fails_closed_on_unrecognized_schemes() {
        let mut config = ServerConfig::from_map(&HashMap::new()).expect("default config");
        config.public_url = "ftp://localhost:8080".to_string();
        config.oidc.redirect_uri = "tauri://localhost/callback".to_string();

        let policy = CookieSecurityPolicy::from_server_config(&config);
        assert_eq!(policy, CookieSecurityPolicy::InsecureNonLoopbackHttp);
        assert!(policy.secure_flag());
    }

    #[test]
    fn secure_post_login_redirect_skips_http_and_tauri_origins() {
        let mut config = ServerConfig::from_map(&HashMap::new()).expect("default config");
        config.public_url = "https://api.example.org".to_string();
        config.oidc.redirect_uri = "https://api.example.org/api/v1/auth/callback".to_string();
        config.web_origins = vec![
            "http://localhost:5173".to_string(),
            "http://tauri.localhost".to_string(),
            "tauri://localhost".to_string(),
            "https://app.example.org".to_string(),
        ];

        let auth = AuthService::in_memory(Arc::new(config));
        assert_eq!(
            auth.post_login_redirect_url().expect("redirect url"),
            "https://app.example.org/"
        );

        // When no https web_origin is configured, fall back to https public_url origin, never http.
        let mut fallback_config = ServerConfig::from_map(&HashMap::new()).expect("default config");
        fallback_config.public_url = "https://dispatch.example.org".to_string();
        fallback_config.oidc.redirect_uri =
            "https://dispatch.example.org/api/v1/auth/callback".to_string();
        let fallback_auth = AuthService::in_memory(Arc::new(fallback_config));
        assert_eq!(
            fallback_auth
                .post_login_redirect_url()
                .expect("fallback redirect url"),
            "https://dispatch.example.org/"
        );
    }

    #[test]
    fn allowed_csrf_origins_includes_public_url_and_excludes_plaintext_http_in_secure_mode() {
        let mut config = ServerConfig::from_map(&HashMap::new()).expect("default config");
        config.public_url = "https://dispatch.example.org".to_string();
        config.oidc.redirect_uri = "https://dispatch.example.org/api/v1/auth/callback".to_string();
        config.web_origins = vec![
            "http://localhost:5173".to_string(),
            "http://tauri.localhost".to_string(),
            "tauri://localhost".to_string(),
            "https://app.example.org".to_string(),
        ];

        let auth = AuthService::in_memory(Arc::new(config));
        let allowed = auth.allowed_csrf_origins();
        assert!(allowed.contains(&"https://dispatch.example.org".to_string()));
        assert!(allowed.contains(&"https://app.example.org".to_string()));
        assert!(allowed.contains(&"tauri://localhost".to_string()));
        assert!(!allowed.contains(&"http://localhost:5173".to_string()));
        assert!(!allowed.contains(&"http://tauri.localhost".to_string()));
    }

    #[tokio::test]
    async fn extend_worker_token_expiry_extends_active_token_and_never_revives_revoked() {
        use std::sync::Mutex;

        let base = Utc::now();
        let clock_now = Arc::new(Mutex::new(base));
        let clock_ref = Arc::clone(&clock_now);
        let clock: Clock = Arc::new(move || *clock_ref.lock().unwrap());
        let config = Arc::new(ServerConfig::from_map(&HashMap::new()).expect("default config"));
        let auth = AuthService::new(
            config,
            Arc::new(InMemorySessionStore::new()),
            Arc::new(InMemoryWorkerTokenStore::new()),
            AuthPolicy::default(),
            clock,
        );

        let org_id = OrgId::new("org_tok_ext").unwrap();
        let agent_id = AgentId::new("agent_tok_ext").unwrap();
        let issued = auth
            .issue_worker_token(
                org_id,
                agent_id,
                Some("approval-test".to_string()),
                Some(60),
            )
            .await
            .expect("issue worker token");
        let initial_expires_at = issued.record.expires_at;

        // Advance clock 45s (still within initial 60s TTL) and extend by 60s -> expires_at = base + 105s.
        *clock_now.lock().unwrap() = base + ChronoDuration::seconds(45);
        assert!(
            auth.extend_worker_token_expiry(&issued.record.token_id, 60)
                .await
                .expect("extend active token"),
            "extending an active worker token must return true"
        );

        // Extending with a shorter TTL must NEVER shorten `expires_at` (monotonic GREATEST).
        assert!(
            auth.extend_worker_token_expiry(&issued.record.token_id, 10)
                .await
                .expect("monotonic extend")
        );
        let stored = auth
            .worker_tokens()
            .find_by_id(&issued.record.token_id)
            .await
            .unwrap()
            .expect("token exists");
        assert_eq!(stored.expires_at, base + ChronoDuration::seconds(105));
        assert!(stored.expires_at > initial_expires_at);

        // Advance clock past the initial 60s TTL (+80s): token must still authenticate cleanly.
        *clock_now.lock().unwrap() = base + ChronoDuration::seconds(80);
        let authed = auth
            .authenticate_worker_token(issued.bearer_token.expose())
            .await
            .expect("extended token must remain valid past initial TTL");
        assert_eq!(authed.token_id, issued.record.token_id);

        // Revoke the token, then attempt to extend expiry: must return false and NEVER revive it.
        assert!(
            auth.revoke_worker_token(&issued.record.token_id)
                .await
                .expect("revoke token")
        );
        *clock_now.lock().unwrap() = base + ChronoDuration::seconds(90);
        assert!(
            !auth
                .extend_worker_token_expiry(&issued.record.token_id, 300)
                .await
                .expect("extend revoked token must succeed with Ok(false)"),
            "extend_worker_token_expiry must return false for a revoked token"
        );
        let after_revoked_extend = auth
            .worker_tokens()
            .find_by_id(&issued.record.token_id)
            .await
            .unwrap()
            .expect("revoked token record retained");
        assert!(after_revoked_extend.revoked_at.is_some());
        assert_eq!(
            after_revoked_extend.expires_at,
            base + ChronoDuration::seconds(105)
        );
        assert!(matches!(
            auth.authenticate_worker_token(issued.bearer_token.expose())
                .await,
            Err(AuthError::Unauthorized)
        ));
    }
}
