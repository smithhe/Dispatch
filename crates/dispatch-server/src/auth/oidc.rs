//! Standard OIDC Discovery + PKCE (S256) + `state` + `nonce` + JWKS ID-token verification.
//!
//! Pure-Rust TLS (`reqwest` with `rustls-tls` + `rustls-tls-native-roots`) — zero native
//! OpenSSL dependencies. Enforces:
//! - Strict pre-dispatch transport validation and bounded response buffering (512 KiB max)
//!   on every outbound OIDC request (discovery, JWKS fetch, and token exchange), permitting
//!   loopback `http://` endpoints ONLY when `OIDC_ISSUER_URL` itself is loopback `http://`.
//! - Single-flight coalescing, failure backoff, and backward wall-clock jump resilience on
//!   discovery/JWKS refreshes.
//! - Asymmetric JWKS signature verification only (no `alg=none`, no symmetric HMAC).
//! - Full claims verification: `iss`, `aud`, `azp`, `exp`, `iat`, `nonce`, and exact `sub`
//!   match against `OIDC_ALLOWED_SUBJECT` (failing closed if `OIDC_ALLOWED_SUBJECT` is unset).
//! - Single-shot JWKS/metadata refresh on unknown signing key (`NoMatchingKey`) to support
//!   live IdP key rotation without enabling refresh floods.

use std::collections::HashMap;
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use dispatch_core::OidcConfig;
use openidconnect::core::{
    CoreAuthenticationFlow, CoreClient, CoreIdToken, CoreJwsSigningAlgorithm, CoreProviderMetadata,
};
use openidconnect::{
    AsyncHttpClient, AuthorizationCode, ClaimsVerificationError, ClientId, CsrfToken, HttpRequest,
    HttpResponse, IssuerUrl, Nonce, PkceCodeChallenge, PkceCodeVerifier, RedirectUrl, Scope,
    SignatureVerificationError, TokenResponse as _,
};
use tokio::sync::{Mutex, RwLock};
use url::{Host, Url};

use super::Clock;
use super::crypto::{
    constant_time_eq_digest, constant_time_eq_str, hash_desktop_flow_verifier, hash_oidc_state,
    hash_oidc_tx_cookie,
};

pub const MAX_PENDING_FLOWS: usize = 512;
const MAX_OIDC_HTTP_RESPONSE_BYTES: usize = 512 * 1024; // 512 KiB hard cap
const METADATA_CACHE_TTL_SECS: i64 = 900; // 15 minutes
const METADATA_MIN_REFRESH_INTERVAL_SECS: i64 = 5;
const METADATA_FAILURE_BACKOFF_SECS: i64 = 5;
const ID_TOKEN_MAX_CLOCK_SKEW_SECS: i64 = 60;
const ID_TOKEN_MAX_AGE_SECS: i64 = 86_400; // 24 hours

/// Explicit asymmetric JWS allowlist for ID token verification.
/// Excludes `alg=none` and symmetric `HS*` algorithms.
const ALLOWED_ID_TOKEN_ALGS: [CoreJwsSigningAlgorithm; 9] = [
    CoreJwsSigningAlgorithm::RsaSsaPkcs1V15Sha256,
    CoreJwsSigningAlgorithm::RsaSsaPkcs1V15Sha384,
    CoreJwsSigningAlgorithm::RsaSsaPkcs1V15Sha512,
    CoreJwsSigningAlgorithm::RsaSsaPssSha256,
    CoreJwsSigningAlgorithm::RsaSsaPssSha384,
    CoreJwsSigningAlgorithm::RsaSsaPssSha512,
    CoreJwsSigningAlgorithm::EcdsaP256Sha256,
    CoreJwsSigningAlgorithm::EcdsaP384Sha384,
    CoreJwsSigningAlgorithm::EdDsa,
];

/// Verified owner identity extracted from an ID token whose signature, claims,
/// nonce, `azp`, and `OIDC_ALLOWED_SUBJECT` check have all succeeded.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedIdentity {
    pub subject: String,
    pub email: Option<String>,
    pub name: Option<String>,
}

/// Flow-specific client binding secret stored hashed alongside a pending PKCE transaction.
#[derive(Clone, Copy, PartialEq, Eq)]
pub enum PendingFlowBinding {
    /// Browser flow bound to the `dispatch_oidc_tx` `HttpOnly` cookie digest.
    Web { tx_cookie_hash: [u8; 32] },
    /// Native desktop/mobile flow bound to the one-time `flow_verifier` digest.
    Desktop { flow_verifier_hash: [u8; 32] },
}

impl fmt::Debug for PendingFlowBinding {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Web { .. } => f
                .debug_struct("Web")
                .field("tx_cookie_hash", &"[REDACTED]")
                .finish(),
            Self::Desktop { .. } => f
                .debug_struct("Desktop")
                .field("flow_verifier_hash", &"[REDACTED]")
                .finish(),
        }
    }
}

/// Server-side pending OIDC + PKCE transaction consumed atomically on callback/exchange.
pub struct PendingAuthFlow {
    pub binding: PendingFlowBinding,
    pub pkce_verifier: PkceCodeVerifier,
    pub nonce: Nonce,
    pub redirect_uri: String,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

impl fmt::Debug for PendingAuthFlow {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PendingAuthFlow")
            .field("binding", &self.binding)
            .field("pkce_verifier", &"[REDACTED]")
            .field("nonce", &"[REDACTED]")
            .field("redirect_uri", &self.redirect_uri)
            .field("created_at", &self.created_at)
            .field("expires_at", &self.expires_at)
            .finish()
    }
}

/// Returned when [`PendingFlowStore`] is saturated with unexpired active login flows.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PendingFlowCapacityError;

/// Bounded in-memory store for in-flight PKCE transactions keyed by hashed `state`.
///
/// Rejects new inserts when saturated rather than evicting active unexpired owner flows, and
/// partitions capacity between Web and Desktop flows so bursts on one initiation endpoint cannot
/// starve the other. Deployments exposed beyond localhost should additionally apply reverse-proxy
/// rate limiting to `/api/v1/auth/login` and `/api/v1/auth/desktop/start`.
pub struct PendingFlowStore {
    max_flows_per_kind: usize,
    flows: Mutex<HashMap<[u8; 32], PendingAuthFlow>>,
}

impl Default for PendingFlowStore {
    fn default() -> Self {
        Self::with_capacity(MAX_PENDING_FLOWS)
    }
}

impl PendingFlowStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_capacity(max_flows_per_kind: usize) -> Self {
        Self {
            max_flows_per_kind: max_flows_per_kind.max(1),
            flows: Mutex::new(HashMap::new()),
        }
    }

    /// Prunes expired flows and checks whether a slot is available for the requested flow kind
    /// before triggering outbound OIDC discovery.
    pub async fn ensure_capacity(
        &self,
        is_web: bool,
        now: DateTime<Utc>,
    ) -> Result<(), PendingFlowCapacityError> {
        let mut guard = self.flows.lock().await;
        guard.retain(|_, existing| existing.expires_at > now);
        let active_for_kind = guard
            .values()
            .filter(|existing| matches!(existing.binding, PendingFlowBinding::Web { .. }) == is_web)
            .count();
        if active_for_kind >= self.max_flows_per_kind {
            return Err(PendingFlowCapacityError);
        }
        Ok(())
    }

    pub async fn insert(
        &self,
        state: &str,
        flow: PendingAuthFlow,
        now: DateTime<Utc>,
    ) -> Result<(), PendingFlowCapacityError> {
        let key = hash_oidc_state(state);
        let is_web = matches!(flow.binding, PendingFlowBinding::Web { .. });
        let mut guard = self.flows.lock().await;
        guard.retain(|_, existing| existing.expires_at > now);
        let active_for_kind = guard
            .values()
            .filter(|existing| matches!(existing.binding, PendingFlowBinding::Web { .. }) == is_web)
            .count();
        if active_for_kind >= self.max_flows_per_kind {
            return Err(PendingFlowCapacityError);
        }
        guard.insert(key, flow);
        Ok(())
    }

    /// Atomically verifies the `Web` transaction cookie binding and expiration under the lock
    /// BEFORE consuming the pending flow. Unbound callers cannot cancel an active web or desktop
    /// flow by submitting a guessed/leaked `state`.
    pub async fn take_web_if_bound(
        &self,
        state: &str,
        raw_tx_cookie: &str,
        now: DateTime<Utc>,
    ) -> Option<PendingAuthFlow> {
        let key = hash_oidc_state(state);
        let mut guard = self.flows.lock().await;
        let is_expired = guard.get(&key).is_some_and(|flow| now >= flow.expires_at);
        if is_expired {
            guard.remove(&key);
            return None;
        }
        let matches = guard
            .get(&key)
            .is_some_and(|flow| verify_web_tx_binding(flow.binding, raw_tx_cookie));
        if matches { guard.remove(&key) } else { None }
    }

    /// Atomically verifies the `Desktop` `flow_verifier` binding and expiration under the lock
    /// BEFORE consuming the pending flow. Unbound callers cannot cancel an active desktop or web
    /// flow by submitting a guessed/leaked `state`.
    pub async fn take_desktop_if_bound(
        &self,
        state: &str,
        raw_flow_verifier: &str,
        now: DateTime<Utc>,
    ) -> Option<PendingAuthFlow> {
        let key = hash_oidc_state(state);
        let mut guard = self.flows.lock().await;
        let is_expired = guard.get(&key).is_some_and(|flow| now >= flow.expires_at);
        if is_expired {
            guard.remove(&key);
            return None;
        }
        let matches = guard
            .get(&key)
            .is_some_and(|flow| verify_desktop_flow_binding(flow.binding, raw_flow_verifier));
        if matches { guard.remove(&key) } else { None }
    }

    /// Discards a pending Web flow for `state` ONLY if the caller presents the matching
    /// `dispatch_oidc_tx` binding cookie, preventing unauthenticated cancellation of
    /// another browser's web flow or a native desktop flow.
    pub async fn discard_web_if_bound(&self, state: &str, raw_tx_cookie: &str) -> bool {
        let key = hash_oidc_state(state);
        let mut guard = self.flows.lock().await;
        let matches = guard
            .get(&key)
            .is_some_and(|flow| verify_web_tx_binding(flow.binding, raw_tx_cookie));
        if matches {
            guard.remove(&key);
        }
        matches
    }
}

impl fmt::Debug for PendingFlowStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PendingFlowStore")
            .field("max_flows_per_kind", &self.max_flows_per_kind)
            .finish_non_exhaustive()
    }
}

/// Internal OIDC failures mapped into secret-free [`super::AuthError`] HTTP responses.
#[derive(Debug, thiserror::Error)]
pub enum OidcFailure {
    #[error("OIDC is not configured")]
    NotConfigured,
    #[error("OIDC_ALLOWED_SUBJECT is required when OIDC is enabled")]
    MissingAllowedSubject,
    #[error("invalid OIDC configuration: {0}")]
    InvalidConfig(&'static str),
    #[error("OIDC discovery failed")]
    DiscoveryFailed,
    #[error("discovered OIDC endpoint violated transport security policy")]
    InsecureDiscoveredEndpoint,
    #[error("OIDC token exchange failed")]
    TokenExchangeFailed,
    #[error("OIDC token response did not contain an ID token")]
    MissingIdToken,
    #[error("OIDC ID token verification failed: {0}")]
    InvalidIdToken(String),
    #[error("OIDC subject is not authorized for this Dispatch instance")]
    ForbiddenSubject,
}

#[derive(Debug, thiserror::Error)]
enum ValidatedHttpError {
    #[error("outbound OIDC request violated transport security policy")]
    InsecureTransport,
    #[error("outbound OIDC HTTP response exceeded maximum allowed size")]
    ResponseTooLarge,
    #[error("failed to build OIDC HTTP response")]
    ResponseBuild,
    #[error("outbound OIDC HTTP request failed")]
    Reqwest(#[from] reqwest::Error),
}

/// Pre-dispatch URL transport validator and bounded-body HTTP adapter wrapping `reqwest::Client`
/// for `openidconnect`.
///
/// Ensures `CoreProviderMetadata::discover_async` (including its internal `jwks_uri` fetch)
/// and token exchange cannot send plaintext HTTP requests unless `allow_loopback_http` is true
/// and the target host is loopback, and caps every response body at `max_response_bytes`.
struct ValidatedHttpClient<'a> {
    inner: &'a reqwest::Client,
    allow_loopback_http: bool,
    max_response_bytes: usize,
}

impl<'c> AsyncHttpClient<'c> for ValidatedHttpClient<'_> {
    type Error = ValidatedHttpError;
    type Future =
        Pin<Box<dyn Future<Output = Result<HttpResponse, Self::Error>> + Send + Sync + 'c>>;

    fn call(&'c self, request: HttpRequest) -> Self::Future {
        let allow_loopback_http = self.allow_loopback_http;
        let max_response_bytes = self.max_response_bytes;
        let inner = self.inner;
        Box::pin(async move {
            let parsed = Url::parse(&request.uri().to_string())
                .map_err(|_| ValidatedHttpError::InsecureTransport)?;
            ensure_transport_allowed(&parsed, allow_loopback_http)
                .map_err(|_| ValidatedHttpError::InsecureTransport)?;

            let req: reqwest::Request = request.try_into()?;
            let mut response = inner.execute(req).await?;

            if let Some(content_length) = response.content_length()
                && content_length > max_response_bytes as u64
            {
                return Err(ValidatedHttpError::ResponseTooLarge);
            }

            let mut builder = http::Response::builder()
                .status(response.status())
                .version(response.version());
            for (name, value) in response.headers() {
                builder = builder.header(name, value);
            }

            let mut body = Vec::new();
            while let Some(chunk) = response.chunk().await? {
                if body.len().saturating_add(chunk.len()) > max_response_bytes {
                    return Err(ValidatedHttpError::ResponseTooLarge);
                }
                body.extend_from_slice(&chunk);
            }

            builder
                .body(body)
                .map_err(|_| ValidatedHttpError::ResponseBuild)
        })
    }
}

#[derive(Clone)]
struct CachedProviderMetadata {
    metadata: CoreProviderMetadata,
    fetched_at: DateTime<Utc>,
}

#[derive(Default)]
struct MetadataCacheState {
    cached: Option<CachedProviderMetadata>,
    last_failure_at: Option<DateTime<Utc>>,
}

/// Manages OIDC provider discovery, PKCE authorization URL creation, code exchange,
/// and strict ID-token verification.
#[derive(Clone)]
pub struct OidcAuthenticator {
    config: Arc<OidcConfig>,
    http_client: reqwest::Client,
    metadata_cache: Arc<RwLock<MetadataCacheState>>,
    refresh_lock: Arc<Mutex<()>>,
    clock: Clock,
}

impl fmt::Debug for OidcAuthenticator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OidcAuthenticator")
            .field("issuer_url", &self.config.issuer_url)
            .field("client_id", &self.config.client_id)
            .field("configured", &self.config.is_configured())
            .finish()
    }
}

/// Prepared PKCE authorization request ready to redirect the user-agent or return to native apps.
pub struct StartedOidcFlow {
    pub authorization_url: Url,
    pub state: CsrfToken,
    pub pkce_verifier: PkceCodeVerifier,
    pub nonce: Nonce,
}

impl OidcAuthenticator {
    pub fn new(config: Arc<OidcConfig>, clock: Clock) -> Result<Self, OidcFailure> {
        let http_client = reqwest::Client::builder()
            // Disable redirects per openidconnect-rs SSRF guidance.
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(Duration::from_secs(5))
            .timeout(Duration::from_secs(10))
            .build()
            .map_err(|_| OidcFailure::InvalidConfig("http_client"))?;

        Ok(Self {
            config,
            http_client,
            metadata_cache: Arc::new(RwLock::new(MetadataCacheState::default())),
            refresh_lock: Arc::new(Mutex::new(())),
            clock,
        })
    }

    /// Validates that [`OidcConfig::is_configured`] holds (`issuer_url`, `client_id`, and
    /// `OIDC_ALLOWED_SUBJECT` are all non-empty), failing closed otherwise.
    fn require_enabled(&self) -> Result<(&str, &str, &str), OidcFailure> {
        let Some(issuer) = self
            .config
            .issuer_url
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err(OidcFailure::NotConfigured);
        };
        let Some(client_id) = self
            .config
            .client_id
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err(OidcFailure::NotConfigured);
        };
        let Some(allowed_subject) = self
            .config
            .allowed_subject
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err(OidcFailure::MissingAllowedSubject);
        };
        debug_assert!(self.config.is_configured());
        Ok((issuer, client_id, allowed_subject))
    }

    fn issuer_allows_loopback_http(issuer_raw: &str) -> Result<bool, OidcFailure> {
        let parsed =
            Url::parse(issuer_raw).map_err(|_| OidcFailure::InvalidConfig("OIDC_ISSUER_URL"))?;
        match parsed.scheme() {
            "https" => Ok(false),
            "http" if is_loopback_url(&parsed) => Ok(true),
            _ => Err(OidcFailure::InvalidConfig("OIDC_ISSUER_URL")),
        }
    }

    fn is_cache_fresh(
        cached: &CachedProviderMetadata,
        now: DateTime<Utc>,
        force_refresh: bool,
        ttl: ChronoDuration,
        min_refresh: ChronoDuration,
    ) -> bool {
        let age = now - cached.fetched_at;
        // Treat backward wall-clock jumps as expired so discovery/JWKS refresh is never frozen.
        age >= ChronoDuration::zero()
            && ((!force_refresh && age < ttl) || (force_refresh && age < min_refresh))
    }

    fn is_failure_backoff_active(
        last_failure: DateTime<Utc>,
        now: DateTime<Utc>,
        backoff: ChronoDuration,
    ) -> bool {
        let elapsed = now - last_failure;
        // Treat backward wall-clock jumps as elapsed so discovery is never locked out.
        elapsed >= ChronoDuration::zero() && elapsed < backoff
    }

    async fn get_provider_metadata(
        &self,
        issuer_raw: &str,
        force_refresh: bool,
    ) -> Result<CoreProviderMetadata, OidcFailure> {
        let allow_loopback_http = Self::issuer_allows_loopback_http(issuer_raw)?;
        let ttl = ChronoDuration::seconds(METADATA_CACHE_TTL_SECS);
        let min_refresh = ChronoDuration::seconds(METADATA_MIN_REFRESH_INTERVAL_SECS);
        let failure_backoff = ChronoDuration::seconds(METADATA_FAILURE_BACKOFF_SECS);

        // Fast path: return cached metadata without acquiring the single-flight refresh lock.
        {
            let now = (self.clock)();
            let guard = self.metadata_cache.read().await;
            if let Some(cached) = guard.cached.as_ref()
                && Self::is_cache_fresh(cached, now, force_refresh, ttl, min_refresh)
            {
                return Ok(cached.metadata.clone());
            }
            if let Some(last_failure) = guard.last_failure_at
                && Self::is_failure_backoff_active(last_failure, now, failure_backoff)
            {
                return Err(OidcFailure::DiscoveryFailed);
            }
        }

        // Single-flight refresh lock prevents concurrent thundering-herd discovery/JWKS calls.
        let _refresh_guard = self.refresh_lock.lock().await;
        let now = (self.clock)();
        {
            let guard = self.metadata_cache.read().await;
            if let Some(cached) = guard.cached.as_ref()
                && Self::is_cache_fresh(cached, now, force_refresh, ttl, min_refresh)
            {
                return Ok(cached.metadata.clone());
            }
            if let Some(last_failure) = guard.last_failure_at
                && Self::is_failure_backoff_active(last_failure, now, failure_backoff)
            {
                return Err(OidcFailure::DiscoveryFailed);
            }
        }

        let issuer_url = IssuerUrl::new(issuer_raw.to_string())
            .map_err(|_| OidcFailure::InvalidConfig("OIDC_ISSUER_URL"))?;
        let validated_http = ValidatedHttpClient {
            inner: &self.http_client,
            allow_loopback_http,
            max_response_bytes: MAX_OIDC_HTTP_RESPONSE_BYTES,
        };

        let discovery_result =
            CoreProviderMetadata::discover_async(issuer_url, &validated_http).await;

        let metadata = match discovery_result {
            Ok(metadata) => metadata,
            Err(err) => {
                tracing::warn!(error = %err, "OIDC discovery failed");
                let mut guard = self.metadata_cache.write().await;
                guard.last_failure_at = Some((self.clock)());
                return Err(OidcFailure::DiscoveryFailed);
            }
        };

        if let Err(err) = validate_discovered_metadata(&metadata, allow_loopback_http) {
            let mut guard = self.metadata_cache.write().await;
            guard.last_failure_at = Some((self.clock)());
            return Err(err);
        }

        let mut guard = self.metadata_cache.write().await;
        guard.cached = Some(CachedProviderMetadata {
            metadata: metadata.clone(),
            fetched_at: (self.clock)(),
        });
        guard.last_failure_at = None;
        Ok(metadata)
    }

    /// Starts a standard OIDC + PKCE (S256) authorization code flow targeting `redirect_uri_raw`.
    pub async fn start_flow(&self, redirect_uri_raw: &str) -> Result<StartedOidcFlow, OidcFailure> {
        let (issuer_raw, client_id_raw, _allowed_subject) = self.require_enabled()?;
        let metadata = self.get_provider_metadata(issuer_raw, false).await?;
        let redirect_url = RedirectUrl::new(redirect_uri_raw.to_string())
            .map_err(|_| OidcFailure::InvalidConfig("redirect_uri"))?;

        let client = CoreClient::from_provider_metadata(
            metadata,
            ClientId::new(client_id_raw.to_string()),
            None,
        )
        .set_redirect_uri(redirect_url);

        let (pkce_challenge, pkce_verifier) = PkceCodeChallenge::new_random_sha256();
        let mut auth_request = client.authorize_url(
            CoreAuthenticationFlow::AuthorizationCode,
            CsrfToken::new_random,
            Nonce::new_random,
        );

        let mut seen_scopes = Vec::new();
        for scope in &self.config.scopes {
            let trimmed = scope.trim();
            if trimmed.is_empty()
                || trimmed == "openid"
                || seen_scopes.iter().any(|existing| existing == trimmed)
            {
                continue;
            }
            seen_scopes.push(trimmed.to_string());
            auth_request = auth_request.add_scope(Scope::new(trimmed.to_string()));
        }

        let (authorization_url, state, nonce) =
            auth_request.set_pkce_challenge(pkce_challenge).url();

        Ok(StartedOidcFlow {
            authorization_url,
            state,
            pkce_verifier,
            nonce,
        })
    }

    /// Exchanges an authorization `code` with its PKCE verifier and strictly verifies the
    /// returned ID token's signature, `iss`, `aud`, `azp`, `exp`, `iat`, `nonce`, and `sub`.
    pub async fn exchange_code_and_verify(
        &self,
        code: String,
        pkce_verifier: PkceCodeVerifier,
        expected_nonce: Nonce,
        redirect_uri_raw: &str,
    ) -> Result<VerifiedIdentity, OidcFailure> {
        let (issuer_raw, client_id_raw, allowed_subject) = self.require_enabled()?;
        let allow_loopback_http = Self::issuer_allows_loopback_http(issuer_raw)?;
        let metadata = self.get_provider_metadata(issuer_raw, false).await?;
        let redirect_url = RedirectUrl::new(redirect_uri_raw.to_string())
            .map_err(|_| OidcFailure::InvalidConfig("redirect_uri"))?;

        let client = CoreClient::from_provider_metadata(
            metadata,
            ClientId::new(client_id_raw.to_string()),
            None,
        )
        .set_redirect_uri(redirect_url.clone());

        let validated_http = ValidatedHttpClient {
            inner: &self.http_client,
            allow_loopback_http,
            max_response_bytes: MAX_OIDC_HTTP_RESPONSE_BYTES,
        };

        let token_response = client
            .exchange_code(AuthorizationCode::new(code))
            .map_err(|_| OidcFailure::InvalidConfig("token_endpoint"))?
            .set_pkce_verifier(pkce_verifier)
            .request_async(&validated_http)
            .await
            .map_err(|err| {
                tracing::warn!(error_kind = ?std::mem::discriminant(&err), "OIDC token exchange failed");
                OidcFailure::TokenExchangeFailed
            })?;

        let id_token = token_response
            .id_token()
            .ok_or(OidcFailure::MissingIdToken)?;

        match self.verify_id_token(
            &client,
            id_token,
            &expected_nonce,
            client_id_raw,
            allowed_subject,
        ) {
            Ok(identity) => Ok(identity),
            Err(VerifyAttemptError::NoMatchingKey) => {
                // Single-shot refresh in case the IdP rotated JWKS keys while cached.
                let refreshed = self.get_provider_metadata(issuer_raw, true).await?;
                let refreshed_client = CoreClient::from_provider_metadata(
                    refreshed,
                    ClientId::new(client_id_raw.to_string()),
                    None,
                )
                .set_redirect_uri(redirect_url);
                self.verify_id_token(
                    &refreshed_client,
                    id_token,
                    &expected_nonce,
                    client_id_raw,
                    allowed_subject,
                )
                .map_err(VerifyAttemptError::into_failure)
            }
            Err(other) => Err(other.into_failure()),
        }
    }

    fn verify_id_token(
        &self,
        client: &CoreClient<
            openidconnect::EndpointSet,
            openidconnect::EndpointNotSet,
            openidconnect::EndpointNotSet,
            openidconnect::EndpointNotSet,
            openidconnect::EndpointMaybeSet,
            openidconnect::EndpointMaybeSet,
        >,
        id_token: &CoreIdToken,
        expected_nonce: &Nonce,
        expected_client_id: &str,
        allowed_subject: &str,
    ) -> Result<VerifiedIdentity, VerifyAttemptError> {
        let clock_for_time = Arc::clone(&self.clock);
        let clock_for_iat = Arc::clone(&self.clock);

        let verifier = client
            .id_token_verifier()
            .set_allowed_algs(ALLOWED_ID_TOKEN_ALGS)
            .set_time_fn(move || (clock_for_time)())
            .set_issue_time_verifier_fn(move |iat| {
                let now = (clock_for_iat)();
                let max_future = now + ChronoDuration::seconds(ID_TOKEN_MAX_CLOCK_SKEW_SECS);
                let max_past = now - ChronoDuration::seconds(ID_TOKEN_MAX_AGE_SECS);
                if iat > max_future {
                    return Err("id token issued in the future".to_string());
                }
                if iat < max_past {
                    return Err("id token issue time is too old".to_string());
                }
                Ok(())
            });

        let claims = match id_token.claims(&verifier, expected_nonce) {
            Ok(claims) => claims,
            Err(ClaimsVerificationError::SignatureVerification(
                SignatureVerificationError::NoMatchingKey,
            )) => return Err(VerifyAttemptError::NoMatchingKey),
            Err(err) => {
                return Err(VerifyAttemptError::Failure(OidcFailure::InvalidIdToken(
                    classify_claims_error(&err).to_string(),
                )));
            }
        };

        // OIDC Core 1.0 §3.1.3.7 step 5: when `azp` is present, verify it matches `client_id`.
        if let Some(azp) = claims.authorized_party()
            && !constant_time_eq_str(azp.as_str(), expected_client_id)
        {
            return Err(VerifyAttemptError::Failure(OidcFailure::InvalidIdToken(
                "invalid_azp".to_string(),
            )));
        }

        if claims.issue_time() > claims.expiration() {
            return Err(VerifyAttemptError::Failure(OidcFailure::InvalidIdToken(
                "iat_after_exp".to_string(),
            )));
        }

        let subject = claims.subject().as_str();
        if subject.is_empty() || !constant_time_eq_str(subject, allowed_subject) {
            return Err(VerifyAttemptError::Failure(OidcFailure::ForbiddenSubject));
        }

        let email = claims.email().map(|email| email.as_str().to_string());
        let name = claims
            .name()
            .and_then(|localized| localized.get(None))
            .map(|name| name.as_str().to_string());

        Ok(VerifiedIdentity {
            subject: subject.to_string(),
            email,
            name,
        })
    }
}

enum VerifyAttemptError {
    NoMatchingKey,
    Failure(OidcFailure),
}

impl VerifyAttemptError {
    fn into_failure(self) -> OidcFailure {
        match self {
            Self::NoMatchingKey => OidcFailure::InvalidIdToken("no_matching_jwk".to_string()),
            Self::Failure(failure) => failure,
        }
    }
}

fn classify_claims_error(err: &ClaimsVerificationError) -> &'static str {
    match err {
        ClaimsVerificationError::Expired(_) => "expired",
        ClaimsVerificationError::InvalidAudience(_) => "invalid_audience",
        ClaimsVerificationError::InvalidAuthContext(_) => "invalid_acr",
        ClaimsVerificationError::InvalidAuthTime(_) => "invalid_auth_time",
        ClaimsVerificationError::InvalidIssuer(_) => "invalid_issuer",
        ClaimsVerificationError::InvalidNonce(_) => "invalid_nonce",
        ClaimsVerificationError::InvalidSubject(_) => "invalid_subject",
        ClaimsVerificationError::SignatureVerification(_) => "invalid_signature",
        ClaimsVerificationError::Unsupported(_) => "unsupported_jwt",
        _ => "invalid_claims",
    }
}

/// Verifies a pending flow's client binding secret in constant time.
pub fn verify_web_tx_binding(binding: PendingFlowBinding, raw_tx_cookie: &str) -> bool {
    match binding {
        PendingFlowBinding::Web { tx_cookie_hash } => {
            let candidate = hash_oidc_tx_cookie(raw_tx_cookie);
            constant_time_eq_digest(&tx_cookie_hash, &candidate)
        }
        PendingFlowBinding::Desktop { .. } => false,
    }
}

/// Verifies a pending desktop flow's one-time `flow_verifier` in constant time.
pub fn verify_desktop_flow_binding(binding: PendingFlowBinding, raw_flow_verifier: &str) -> bool {
    match binding {
        PendingFlowBinding::Desktop { flow_verifier_hash } => {
            let candidate = hash_desktop_flow_verifier(raw_flow_verifier);
            constant_time_eq_digest(&flow_verifier_hash, &candidate)
        }
        PendingFlowBinding::Web { .. } => false,
    }
}

fn validate_discovered_metadata(
    metadata: &CoreProviderMetadata,
    allow_loopback_http: bool,
) -> Result<(), OidcFailure> {
    ensure_transport_allowed(metadata.authorization_endpoint().url(), allow_loopback_http)?;
    ensure_transport_allowed(metadata.jwks_uri().url(), allow_loopback_http)?;
    let token_endpoint = metadata
        .token_endpoint()
        .ok_or(OidcFailure::InvalidConfig("token_endpoint"))?;
    ensure_transport_allowed(token_endpoint.url(), allow_loopback_http)?;
    Ok(())
}

pub(crate) fn ensure_transport_allowed(
    url: &Url,
    allow_loopback_http: bool,
) -> Result<(), OidcFailure> {
    match url.scheme() {
        "https" => Ok(()),
        "http" if allow_loopback_http && is_loopback_url(url) => Ok(()),
        _ => Err(OidcFailure::InsecureDiscoveredEndpoint),
    }
}

pub(crate) fn is_loopback_url(url: &Url) -> bool {
    match url.host() {
        Some(Host::Domain(domain)) => {
            let trimmed = domain.strip_suffix('.').unwrap_or(domain);
            trimmed.eq_ignore_ascii_case("localhost")
        }
        Some(Host::Ipv4(ip)) => ip.is_loopback(),
        Some(Host::Ipv6(ip)) => ip.is_loopback(),
        None => false,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::Router;
    use axum::routing::get;
    use tokio::net::TcpListener;

    use super::*;

    #[test]
    fn https_issuer_rejects_loopback_http_discovered_endpoints() {
        let loopback = Url::parse("http://127.0.0.1:8081/token").unwrap();
        let https = Url::parse("https://id.example.org/token").unwrap();

        assert!(ensure_transport_allowed(&https, false).is_ok());
        assert!(ensure_transport_allowed(&loopback, false).is_err());
        assert!(ensure_transport_allowed(&loopback, true).is_ok());
        assert!(
            ensure_transport_allowed(
                &Url::parse("http://remote.example.org/token").unwrap(),
                true
            )
            .is_err()
        );
    }

    #[tokio::test]
    async fn validated_http_client_blocks_loopback_http_before_dispatch_and_caps_response_size() {
        let jwks_hits = Arc::new(AtomicUsize::new(0));
        let jwks_hits_clone = Arc::clone(&jwks_hits);

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let app = Router::new()
            .route(
                "/jwks",
                get(move || {
                    let hits = Arc::clone(&jwks_hits_clone);
                    async move {
                        hits.fetch_add(1, Ordering::SeqCst);
                        r#"{"keys":[]}"#
                    }
                }),
            )
            .route("/oversized", get(|| async { "x".repeat(4096) }));

        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();

        // 1. With allow_loopback_http = false (HTTPS issuer), a real reachable loopback
        //    http://127.0.0.1:<port>/jwks endpoint is blocked BEFORE dispatch (0 hits).
        let strict_http = ValidatedHttpClient {
            inner: &client,
            allow_loopback_http: false,
            max_response_bytes: 1024,
        };
        let jwks_req = http::Request::builder()
            .method(http::Method::GET)
            .uri(format!("http://{addr}/jwks"))
            .body(Vec::new())
            .unwrap();
        let err = AsyncHttpClient::call(&strict_http, jwks_req)
            .await
            .expect_err("strict HTTPS client must block loopback HTTP before dispatch");
        assert!(matches!(err, ValidatedHttpError::InsecureTransport));
        assert_eq!(jwks_hits.load(Ordering::SeqCst), 0);

        // 2. With allow_loopback_http = true, the same loopback endpoint succeeds within cap.
        let loopback_http = ValidatedHttpClient {
            inner: &client,
            allow_loopback_http: true,
            max_response_bytes: 1024,
        };
        let jwks_req_ok = http::Request::builder()
            .method(http::Method::GET)
            .uri(format!("http://{addr}/jwks"))
            .body(Vec::new())
            .unwrap();
        let resp = AsyncHttpClient::call(&loopback_http, jwks_req_ok)
            .await
            .expect("loopback HTTP allowed");
        assert_eq!(resp.status(), http::StatusCode::OK);
        assert_eq!(jwks_hits.load(Ordering::SeqCst), 1);

        // 3. Responses exceeding max_response_bytes are rejected cleanly.
        let huge_req = http::Request::builder()
            .method(http::Method::GET)
            .uri(format!("http://{addr}/oversized"))
            .body(Vec::new())
            .unwrap();
        let err = AsyncHttpClient::call(&loopback_http, huge_req)
            .await
            .expect_err("oversized body must be rejected");
        assert!(matches!(err, ValidatedHttpError::ResponseTooLarge));

        handle.abort();
    }

    #[tokio::test]
    async fn validated_http_client_enforces_streaming_chunk_cap_without_content_length() {
        use axum::body::Body;
        use axum::response::Response;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();

        let app = Router::new().route(
            "/chunked-oversized",
            get(|| async {
                let chunks = vec![
                    Ok::<_, std::io::Error>(vec![b'a'; 512]),
                    Ok(vec![b'b'; 512]),
                    Ok(vec![b'c'; 512]),
                ];
                let stream = futures_util::stream::iter(chunks);
                Response::builder()
                    .status(http::StatusCode::OK)
                    .body(Body::from_stream(stream))
                    .unwrap()
            }),
        );

        let handle = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let client = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap();
        let loopback_http = ValidatedHttpClient {
            inner: &client,
            allow_loopback_http: true,
            max_response_bytes: 1024,
        };

        let req = http::Request::builder()
            .method(http::Method::GET)
            .uri(format!("http://{addr}/chunked-oversized"))
            .body(Vec::new())
            .unwrap();
        let err = AsyncHttpClient::call(&loopback_http, req)
            .await
            .expect_err("chunked response exceeding streaming cap must fail closed");
        assert!(matches!(err, ValidatedHttpError::ResponseTooLarge));

        handle.abort();
    }
}
