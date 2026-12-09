//! Standard OIDC Discovery + PKCE (S256) + `state` + `nonce` + JWKS ID-token verification.
//!
//! Pure-Rust TLS (`reqwest` with `rustls-tls`) — zero native OpenSSL dependencies.
//! Enforces:
//! - Strict HTTPS on discovered non-loopback OIDC endpoints.
//! - Asymmetric JWKS signature verification only (no `alg=none`, no symmetric HMAC).
//! - Full claims verification: `iss`, `aud`, `exp`, `iat`, `nonce`, and exact `sub` match against
//!   `OIDC_ALLOWED_SUBJECT` (failing closed if `OIDC_ALLOWED_SUBJECT` is unset).
//! - Single-shot JWKS/metadata refresh on unknown signing key (`NoMatchingKey`) to support
//!   live IdP key rotation without enabling refresh floods.

use std::collections::HashMap;
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use dispatch_core::OidcConfig;
use openidconnect::core::{
    CoreAuthenticationFlow, CoreClient, CoreIdToken, CoreJwsSigningAlgorithm, CoreProviderMetadata,
};
use openidconnect::{
    AuthorizationCode, ClaimsVerificationError, ClientId, CsrfToken, IssuerUrl, Nonce,
    PkceCodeChallenge, PkceCodeVerifier, RedirectUrl, Scope, SignatureVerificationError,
    TokenResponse as _,
};
use tokio::sync::{Mutex, RwLock};
use url::{Host, Url};

use super::Clock;
use super::crypto::{
    constant_time_eq_digest, constant_time_eq_str, hash_desktop_flow_verifier, hash_oidc_state,
    hash_oidc_tx_cookie,
};

const MAX_PENDING_FLOWS: usize = 512;
const METADATA_CACHE_TTL_SECS: i64 = 900; // 15 minutes
const METADATA_MIN_REFRESH_INTERVAL_SECS: i64 = 5;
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
/// nonce, and `OIDC_ALLOWED_SUBJECT` check have all succeeded.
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

/// Bounded in-memory store for in-flight PKCE transactions keyed by hashed `state`.
#[derive(Default)]
pub struct PendingFlowStore {
    flows: Mutex<HashMap<[u8; 32], PendingAuthFlow>>,
}

impl PendingFlowStore {
    pub fn new() -> Self {
        Self::default()
    }

    pub async fn insert(&self, state: &str, flow: PendingAuthFlow, now: DateTime<Utc>) {
        let key = hash_oidc_state(state);
        let mut guard = self.flows.lock().await;
        guard.retain(|_, existing| existing.expires_at > now);
        if guard.len() >= MAX_PENDING_FLOWS
            && let Some(oldest_key) = guard
                .iter()
                .min_by_key(|(_, entry)| entry.created_at)
                .map(|(k, _)| *k)
        {
            guard.remove(&oldest_key);
        }
        guard.insert(key, flow);
    }

    /// Atomically removes and returns the pending flow for `state`, ensuring single-use replay
    /// protection even if downstream token exchange fails.
    pub async fn take(&self, state: &str, now: DateTime<Utc>) -> Option<PendingAuthFlow> {
        let key = hash_oidc_state(state);
        let mut guard = self.flows.lock().await;
        let flow = guard.remove(&key)?;
        if now >= flow.expires_at {
            return None;
        }
        Some(flow)
    }

    /// Discards any pending flow for `state` without returning it (e.g., on IdP error redirect).
    pub async fn discard(&self, state: &str) {
        let key = hash_oidc_state(state);
        let mut guard = self.flows.lock().await;
        guard.remove(&key);
    }
}

impl fmt::Debug for PendingFlowStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PendingFlowStore").finish_non_exhaustive()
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

#[derive(Clone)]
struct CachedProviderMetadata {
    metadata: CoreProviderMetadata,
    fetched_at: DateTime<Utc>,
}

/// Manages OIDC provider discovery, PKCE authorization URL creation, code exchange,
/// and strict ID-token verification.
#[derive(Clone)]
pub struct OidcAuthenticator {
    config: Arc<OidcConfig>,
    http_client: reqwest::Client,
    metadata_cache: Arc<RwLock<Option<CachedProviderMetadata>>>,
    clock: Clock,
}

impl fmt::Debug for OidcAuthenticator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OidcAuthenticator")
            .field("issuer_url", &self.config.issuer_url)
            .field("client_id", &self.config.client_id)
            .field(
                "allowed_subject_configured",
                &self.config.allowed_subject.is_some(),
            )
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
            metadata_cache: Arc::new(RwLock::new(None)),
            clock,
        })
    }

    /// Validates that OIDC is fully configured AND `OIDC_ALLOWED_SUBJECT` is set (fail closed).
    fn require_enabled(&self) -> Result<(&str, &str, &str), OidcFailure> {
        let Some(issuer) = self.config.issuer_url.as_deref() else {
            return Err(OidcFailure::NotConfigured);
        };
        let Some(client_id) = self.config.client_id.as_deref() else {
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
        Ok((issuer, client_id, allowed_subject))
    }

    async fn get_provider_metadata(
        &self,
        issuer_raw: &str,
        force_refresh: bool,
    ) -> Result<CoreProviderMetadata, OidcFailure> {
        let now = (self.clock)();
        let ttl = ChronoDuration::seconds(METADATA_CACHE_TTL_SECS);
        let min_refresh = ChronoDuration::seconds(METADATA_MIN_REFRESH_INTERVAL_SECS);

        {
            let guard = self.metadata_cache.read().await;
            if let Some(cached) = guard.as_ref() {
                let age = now - cached.fetched_at;
                if !force_refresh && age < ttl {
                    return Ok(cached.metadata.clone());
                }
                if force_refresh && age < min_refresh {
                    // Rate-limit forced refreshes to avoid JWKS refresh-flood DoS.
                    return Ok(cached.metadata.clone());
                }
            }
        }

        let issuer_url = IssuerUrl::new(issuer_raw.to_string())
            .map_err(|_| OidcFailure::InvalidConfig("OIDC_ISSUER_URL"))?;
        let metadata = CoreProviderMetadata::discover_async(issuer_url, &self.http_client)
            .await
            .map_err(|err| {
                tracing::warn!(error = %err, "OIDC discovery failed");
                OidcFailure::DiscoveryFailed
            })?;

        validate_discovered_metadata(&metadata)?;

        let mut guard = self.metadata_cache.write().await;
        *guard = Some(CachedProviderMetadata {
            metadata: metadata.clone(),
            fetched_at: now,
        });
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
    /// returned ID token's signature, `iss`, `aud`, `exp`, `iat`, `nonce`, and `sub`.
    pub async fn exchange_code_and_verify(
        &self,
        code: String,
        pkce_verifier: PkceCodeVerifier,
        expected_nonce: Nonce,
        redirect_uri_raw: &str,
    ) -> Result<VerifiedIdentity, OidcFailure> {
        let (issuer_raw, client_id_raw, allowed_subject) = self.require_enabled()?;
        let metadata = self.get_provider_metadata(issuer_raw, false).await?;
        let redirect_url = RedirectUrl::new(redirect_uri_raw.to_string())
            .map_err(|_| OidcFailure::InvalidConfig("redirect_uri"))?;

        let client = CoreClient::from_provider_metadata(
            metadata,
            ClientId::new(client_id_raw.to_string()),
            None,
        )
        .set_redirect_uri(redirect_url.clone());

        let token_response = client
            .exchange_code(AuthorizationCode::new(code))
            .map_err(|_| OidcFailure::InvalidConfig("token_endpoint"))?
            .set_pkce_verifier(pkce_verifier)
            .request_async(&self.http_client)
            .await
            .map_err(|err| {
                tracing::warn!(error_kind = ?std::mem::discriminant(&err), "OIDC token exchange failed");
                OidcFailure::TokenExchangeFailed
            })?;

        let id_token = token_response
            .id_token()
            .ok_or(OidcFailure::MissingIdToken)?;

        match self.verify_id_token(&client, id_token, &expected_nonce, allowed_subject) {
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

fn validate_discovered_metadata(metadata: &CoreProviderMetadata) -> Result<(), OidcFailure> {
    ensure_https_or_loopback(metadata.authorization_endpoint().url())?;
    ensure_https_or_loopback(metadata.jwks_uri().url())?;
    let token_endpoint = metadata
        .token_endpoint()
        .ok_or(OidcFailure::InvalidConfig("token_endpoint"))?;
    ensure_https_or_loopback(token_endpoint.url())?;
    Ok(())
}

fn ensure_https_or_loopback(url: &Url) -> Result<(), OidcFailure> {
    match url.scheme() {
        "https" => Ok(()),
        "http" if is_loopback_url(url) => Ok(()),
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
