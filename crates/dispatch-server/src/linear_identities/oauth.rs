//! Secret-safe Linear `actor=app` OAuth 2.0 credential store, token exchange, and proactive
//! near-expiry refresh client.

use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, RwLock};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, Duration as ChronoDuration, Utc};
use dispatch_core::{AgentId, OrgId};
use reqwest::header::{ACCEPT, CONTENT_TYPE, HeaderMap, HeaderValue};
use serde::Deserialize;
use subtle::ConstantTimeEq as _;
use url::Url;
use zeroize::Zeroizing;

use super::LinearIdentityError;
use super::config::{
    LinearIdentitiesConfig, MAX_HTTP_ERROR_BODY_BYTES, read_bounded_strict,
    read_bounded_truncating, redact_secrets, truncate_snippet, validate_https_or_loopback_url,
};

/// Zeroizing, constant-time-comparable OAuth secret wrapper.
///
/// - Renders `[REDACTED]` in [`fmt::Debug`].
/// - Intentionally omits [`fmt::Display`] and `Serialize` so credentials never leak into logs,
///   errors, or JSON payloads.
/// - Zeroizes backing heap memory on drop via [`zeroize::Zeroizing`].
#[derive(Clone)]
pub struct OAuthSecret(Zeroizing<String>);

impl OAuthSecret {
    /// Wraps a raw OAuth secret (e.g., `client_secret` or `refresh_token`) after trimming outer whitespace.
    pub fn new_secret(raw: impl Into<String>) -> Self {
        let input = Zeroizing::new(raw.into());
        Self(Zeroizing::new(input.trim().to_string()))
    }

    /// Wraps an OAuth bearer access token, normalizing away an optional leading `Bearer ` prefix.
    pub fn new_bearer_token(raw: impl Into<String>) -> Self {
        let input = Zeroizing::new(raw.into());
        let trimmed = input.trim();
        let bare = strip_bearer_prefix(trimmed);
        Self(Zeroizing::new(bare))
    }

    /// Exposes the bare secret slice strictly for outbound HTTP header or form-body construction.
    pub fn expose(&self) -> &str {
        self.0.as_str()
    }

    /// Returns `true` when the secret is empty or whitespace-only.
    pub fn is_empty(&self) -> bool {
        self.0.trim().is_empty()
    }

    /// Validates that the secret is non-empty and safe for HTTP header/form transmission.
    pub fn validate_non_empty(&self, field: &'static str) -> Result<(), LinearIdentityError> {
        let raw = self.expose();
        if raw.trim().is_empty() {
            return Err(LinearIdentityError::InvalidField {
                field,
                reason: "must not be empty".to_string(),
            });
        }
        if raw.bytes().any(|b| b.is_ascii_control()) {
            return Err(LinearIdentityError::InvalidField {
                field,
                reason: "must not contain control characters".to_string(),
            });
        }
        Ok(())
    }

    /// Builds a zeroizing `Bearer <token>` Authorization header string.
    pub(crate) fn bearer_header_value(&self) -> Result<Zeroizing<String>, LinearIdentityError> {
        self.validate_non_empty("access_token")?;
        let header = Zeroizing::new(format!("Bearer {}", self.expose()));
        if http::header::HeaderValue::from_str(&header).is_err() {
            return Err(LinearIdentityError::InvalidField {
                field: "access_token",
                reason: "contains invalid HTTP header characters".to_string(),
            });
        }
        Ok(header)
    }
}

impl PartialEq for OAuthSecret {
    fn eq(&self, other: &Self) -> bool {
        let a = self.0.as_bytes();
        let b = other.0.as_bytes();
        a.len() == b.len() && bool::from(a.ct_eq(b))
    }
}

impl Eq for OAuthSecret {}

impl fmt::Debug for OAuthSecret {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

fn strip_bearer_prefix(value: &str) -> String {
    if value.eq_ignore_ascii_case("bearer") {
        return String::new();
    }
    let bytes = value.as_bytes();
    if bytes.len() >= 7
        && bytes[..6].eq_ignore_ascii_case(b"bearer")
        && bytes[6].is_ascii_whitespace()
    {
        value[6..].trim().to_string()
    } else {
        value.to_string()
    }
}

/// OAuth application client credentials for a single agent's Linear `actor=app` OAuth app.
#[derive(Clone, PartialEq, Eq)]
pub struct LinearOAuthAppCredentials {
    pub client_id: String,
    pub client_secret: OAuthSecret,
    pub redirect_uri: Option<String>,
}

impl fmt::Debug for LinearOAuthAppCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LinearOAuthAppCredentials")
            .field("client_id", &self.client_id)
            .field("client_secret", &"[REDACTED]")
            .field("redirect_uri", &self.redirect_uri)
            .finish()
    }
}

/// Stored `actor=app` OAuth 2.0 bearer token set for an addressable organizational agent.
///
/// Intentionally omits `Serialize` and redacts secret fields in [`fmt::Debug`].
#[derive(Clone, PartialEq, Eq)]
pub struct LinearAgentToken {
    pub access_token: OAuthSecret,
    pub refresh_token: Option<OAuthSecret>,
    pub token_type: String,
    pub scopes: Vec<String>,
    pub expires_at: Option<DateTime<Utc>>,
    pub actor_mode: String,
    pub obtained_at: DateTime<Utc>,
}

impl LinearAgentToken {
    /// Creates a new `actor=app` bearer token with optional refresh token and expiry.
    pub fn new(
        access_token: OAuthSecret,
        refresh_token: Option<OAuthSecret>,
        scopes: Vec<String>,
        expires_at: Option<DateTime<Utc>>,
        obtained_at: DateTime<Utc>,
    ) -> Self {
        Self {
            access_token,
            refresh_token,
            token_type: "Bearer".to_string(),
            scopes,
            expires_at,
            actor_mode: "app".to_string(),
            obtained_at,
        }
    }

    /// Returns `true` if `expires_at` is present and at or before `now`.
    pub fn is_expired_at(&self, now: DateTime<Utc>) -> bool {
        self.expires_at.is_some_and(|exp| exp <= now)
    }

    /// Returns `true` if `expires_at` is within `leeway` of `now` (or already expired).
    pub fn needs_refresh_at(&self, now: DateTime<Utc>, leeway: Duration) -> bool {
        let Some(exp) = self.expires_at else {
            return false;
        };
        let Ok(leeway_chrono) = ChronoDuration::from_std(leeway) else {
            // A leeway beyond `chrono::Duration`'s range spans every finite expiration timestamp.
            return true;
        };
        match now.checked_add_signed(leeway_chrono) {
            Some(threshold) => exp <= threshold,
            // Overflowing `DateTime<Utc>::MAX_UTC` means `exp` is strictly within `leeway` of `now`.
            None => true,
        }
    }

    /// Returns the zeroizing `Authorization: Bearer <token>` header value.
    pub fn authorization_header_value(&self) -> Result<Zeroizing<String>, LinearIdentityError> {
        self.access_token.bearer_header_value()
    }
}

impl fmt::Debug for LinearAgentToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LinearAgentToken")
            .field("access_token", &"[REDACTED]")
            .field(
                "refresh_token",
                &self.refresh_token.as_ref().map(|_| "[REDACTED]"),
            )
            .field("token_type", &self.token_type)
            .field("scopes", &self.scopes)
            .field("expires_at", &self.expires_at)
            .field("actor_mode", &self.actor_mode)
            .field("obtained_at", &self.obtained_at)
            .finish()
    }
}

/// Secret storage boundary for per-agent Linear `actor=app` OAuth tokens and app credentials.
#[async_trait]
pub trait LinearAgentTokenStore: Send + Sync {
    async fn put_token(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        token: LinearAgentToken,
    ) -> Result<(), LinearIdentityError>;

    /// Atomically replaces the stored token for `(org_id, agent_id)` only when its current
    /// `access_token` matches `expected_access_token` (constant-time equality).
    ///
    /// Returns `Ok(true)` when the swap succeeded, or `Ok(false)` when no token is present or a
    /// concurrent caller already replaced it.
    async fn put_token_if_current(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        expected_access_token: &OAuthSecret,
        token: LinearAgentToken,
    ) -> Result<bool, LinearIdentityError>;

    async fn get_token(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<LinearAgentToken>, LinearIdentityError>;

    async fn delete_token(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<bool, LinearIdentityError>;

    /// Atomically deletes the stored token for `(org_id, agent_id)` only when its current
    /// `access_token` matches `expected_access_token` (constant-time equality).
    ///
    /// Returns `Ok(true)` when the matching token was removed, or `Ok(false)` when no token is
    /// present or a concurrent caller already replaced it.
    async fn delete_token_if_current(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        expected_access_token: &OAuthSecret,
    ) -> Result<bool, LinearIdentityError>;

    async fn put_app_credentials(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        credentials: LinearOAuthAppCredentials,
    ) -> Result<(), LinearIdentityError>;

    async fn get_app_credentials(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<LinearOAuthAppCredentials>, LinearIdentityError>;
}

#[derive(Default)]
struct InMemoryTokenState {
    tokens: HashMap<(OrgId, AgentId), LinearAgentToken>,
    credentials: HashMap<(OrgId, AgentId), LinearOAuthAppCredentials>,
}

/// Thread-safe in-memory [`LinearAgentTokenStore`] with redacted `Debug` output.
#[derive(Default)]
pub struct InMemoryLinearAgentTokenStore {
    state: RwLock<InMemoryTokenState>,
}

impl fmt::Debug for InMemoryLinearAgentTokenStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let guard = self.state.read().expect("lock poisoned");
        f.debug_struct("InMemoryLinearAgentTokenStore")
            .field("token_count", &guard.tokens.len())
            .field("credential_count", &guard.credentials.len())
            .finish()
    }
}

impl InMemoryLinearAgentTokenStore {
    pub fn new() -> Self {
        Self::default()
    }
}

#[async_trait]
impl LinearAgentTokenStore for InMemoryLinearAgentTokenStore {
    async fn put_token(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        token: LinearAgentToken,
    ) -> Result<(), LinearIdentityError> {
        token.access_token.validate_non_empty("access_token")?;
        if let Some(ref refresh) = token.refresh_token {
            refresh.validate_non_empty("refresh_token")?;
        }
        let mut guard = self.state.write().expect("lock poisoned");
        guard
            .tokens
            .insert((org_id.clone(), agent_id.clone()), token);
        Ok(())
    }

    async fn put_token_if_current(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        expected_access_token: &OAuthSecret,
        token: LinearAgentToken,
    ) -> Result<bool, LinearIdentityError> {
        token.access_token.validate_non_empty("access_token")?;
        if let Some(ref refresh) = token.refresh_token {
            refresh.validate_non_empty("refresh_token")?;
        }
        let mut guard = self.state.write().expect("lock poisoned");
        let key = (org_id.clone(), agent_id.clone());
        let matches = guard
            .tokens
            .get(&key)
            .is_some_and(|existing| existing.access_token == *expected_access_token);
        if !matches {
            return Ok(false);
        }
        guard.tokens.insert(key, token);
        Ok(true)
    }

    async fn get_token(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<LinearAgentToken>, LinearIdentityError> {
        let guard = self.state.read().expect("lock poisoned");
        Ok(guard
            .tokens
            .get(&(org_id.clone(), agent_id.clone()))
            .cloned())
    }

    async fn delete_token(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<bool, LinearIdentityError> {
        let mut guard = self.state.write().expect("lock poisoned");
        Ok(guard
            .tokens
            .remove(&(org_id.clone(), agent_id.clone()))
            .is_some())
    }

    async fn delete_token_if_current(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        expected_access_token: &OAuthSecret,
    ) -> Result<bool, LinearIdentityError> {
        let mut guard = self.state.write().expect("lock poisoned");
        let key = (org_id.clone(), agent_id.clone());
        let matches = guard
            .tokens
            .get(&key)
            .is_some_and(|existing| existing.access_token == *expected_access_token);
        if !matches {
            return Ok(false);
        }
        guard.tokens.remove(&key);
        Ok(true)
    }

    async fn put_app_credentials(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
        credentials: LinearOAuthAppCredentials,
    ) -> Result<(), LinearIdentityError> {
        if credentials.client_id.trim().is_empty() {
            return Err(LinearIdentityError::InvalidField {
                field: "client_id",
                reason: "must not be empty".to_string(),
            });
        }
        credentials
            .client_secret
            .validate_non_empty("client_secret")?;
        let mut guard = self.state.write().expect("lock poisoned");
        guard
            .credentials
            .insert((org_id.clone(), agent_id.clone()), credentials);
        Ok(())
    }

    async fn get_app_credentials(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Result<Option<LinearOAuthAppCredentials>, LinearIdentityError> {
        let guard = self.state.read().expect("lock poisoned");
        Ok(guard
            .credentials
            .get(&(org_id.clone(), agent_id.clone()))
            .cloned())
    }
}

#[derive(Deserialize)]
struct RawOAuthTokenResponse {
    access_token: String,
    #[serde(default)]
    refresh_token: Option<String>,
    #[serde(default)]
    token_type: Option<String>,
    #[serde(default)]
    expires_in: Option<i64>,
    #[serde(default)]
    scope: Option<String>,
}

/// Pure-Rust (`rustls`) OAuth 2.0 client for Linear `actor=app` token exchange and refresh.
///
/// Enforces HTTPS on all non-loopback endpoints (loopback HTTP allowed for mock tests),
/// disables HTTP redirects, bounds response body sizes, and redacts every secret from errors.
type RefreshLockMap = Mutex<HashMap<(OrgId, AgentId), Arc<tokio::sync::Mutex<()>>>>;

#[derive(Clone)]
pub struct LinearOAuthClient {
    config: LinearIdentitiesConfig,
    client: reqwest::Client,
    refresh_locks: Arc<RefreshLockMap>,
}

impl fmt::Debug for LinearOAuthClient {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LinearOAuthClient")
            .field("oauth_token_url", &self.config.oauth_token_url)
            .field("http_timeout", &self.config.http_timeout)
            .field("token_refresh_leeway", &self.config.token_refresh_leeway)
            .field("max_response_bytes", &self.config.max_response_bytes)
            .finish()
    }
}

impl LinearOAuthClient {
    pub fn new(config: LinearIdentitiesConfig) -> Result<Self, LinearIdentityError> {
        config.validate()?;
        let client = reqwest::Client::builder()
            .timeout(config.http_timeout)
            .redirect(reqwest::redirect::Policy::none())
            .user_agent(&config.user_agent)
            .build()
            .map_err(|err| LinearIdentityError::Http(err.to_string()))?;

        Ok(Self {
            config,
            client,
            refresh_locks: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    fn per_agent_refresh_lock(
        &self,
        org_id: &OrgId,
        agent_id: &AgentId,
    ) -> Arc<tokio::sync::Mutex<()>> {
        let mut locks = self.refresh_locks.lock().expect("lock poisoned");
        Arc::clone(
            locks
                .entry((org_id.clone(), agent_id.clone()))
                .or_insert_with(|| Arc::new(tokio::sync::Mutex::new(()))),
        )
    }

    pub fn config(&self) -> &LinearIdentitiesConfig {
        &self.config
    }

    /// Builds a Linear OAuth 2.0 authorization URL with `actor=app`.
    pub fn build_authorize_url(
        &self,
        client_id: &str,
        redirect_uri: &str,
        scopes: &[String],
        state: &str,
    ) -> Result<Url, LinearIdentityError> {
        if client_id.trim().is_empty() {
            return Err(LinearIdentityError::InvalidField {
                field: "client_id",
                reason: "must not be empty".to_string(),
            });
        }
        if state.trim().is_empty() {
            return Err(LinearIdentityError::InvalidField {
                field: "state",
                reason: "must not be empty".to_string(),
            });
        }
        validate_https_or_loopback_url(redirect_uri, "redirect_uri")?;
        let mut url = validate_https_or_loopback_url(
            &self.config.oauth_authorize_url,
            "oauth_authorize_url",
        )?;
        {
            let mut pairs = url.query_pairs_mut();
            pairs.append_pair("response_type", "code");
            pairs.append_pair("client_id", client_id.trim());
            pairs.append_pair("redirect_uri", redirect_uri.trim());
            pairs.append_pair("actor", "app");
            pairs.append_pair("state", state.trim());
            if !scopes.is_empty() {
                pairs.append_pair("scope", &scopes.join(","));
            }
        }
        Ok(url)
    }

    /// Exchanges an `actor=app` OAuth 2.0 authorization code for access + refresh tokens.
    pub async fn exchange_authorization_code(
        &self,
        credentials: &LinearOAuthAppCredentials,
        code: &str,
        redirect_uri: &str,
    ) -> Result<LinearAgentToken, LinearIdentityError> {
        credentials
            .client_secret
            .validate_non_empty("client_secret")?;
        if credentials.client_id.trim().is_empty() {
            return Err(LinearIdentityError::InvalidField {
                field: "client_id",
                reason: "must not be empty".to_string(),
            });
        }
        let trimmed_code = code.trim();
        if trimmed_code.is_empty() {
            return Err(LinearIdentityError::InvalidField {
                field: "code",
                reason: "authorization code must not be empty".to_string(),
            });
        }
        validate_https_or_loopback_url(redirect_uri, "redirect_uri")?;

        let form = [
            ("grant_type", "authorization_code"),
            ("code", trimmed_code),
            ("redirect_uri", redirect_uri.trim()),
            ("client_id", credentials.client_id.trim()),
            ("client_secret", credentials.client_secret.expose()),
            ("actor", "app"),
        ];
        self.post_token_form(&form, &[credentials.client_secret.expose(), trimmed_code])
            .await
    }

    /// Exchanges OAuth 2.0 `client_credentials` with `actor=app` for an agent access token.
    pub async fn exchange_client_credentials(
        &self,
        credentials: &LinearOAuthAppCredentials,
        scopes: &[String],
    ) -> Result<LinearAgentToken, LinearIdentityError> {
        credentials
            .client_secret
            .validate_non_empty("client_secret")?;
        if credentials.client_id.trim().is_empty() {
            return Err(LinearIdentityError::InvalidField {
                field: "client_id",
                reason: "must not be empty".to_string(),
            });
        }
        let scope_str = scopes.join(",");
        let mut form = vec![
            ("grant_type", "client_credentials"),
            ("client_id", credentials.client_id.trim()),
            ("client_secret", credentials.client_secret.expose()),
            ("actor", "app"),
        ];
        if !scope_str.is_empty() {
            form.push(("scope", scope_str.as_str()));
        }
        self.post_token_form(&form, &[credentials.client_secret.expose()])
            .await
    }

    /// Refreshes an existing `actor=app` OAuth access token using its `refresh_token`.
    pub async fn refresh_access_token(
        &self,
        credentials: &LinearOAuthAppCredentials,
        refresh_token: &OAuthSecret,
    ) -> Result<LinearAgentToken, LinearIdentityError> {
        credentials
            .client_secret
            .validate_non_empty("client_secret")?;
        refresh_token.validate_non_empty("refresh_token")?;
        if credentials.client_id.trim().is_empty() {
            return Err(LinearIdentityError::InvalidField {
                field: "client_id",
                reason: "must not be empty".to_string(),
            });
        }
        let form = [
            ("grant_type", "refresh_token"),
            ("refresh_token", refresh_token.expose()),
            ("client_id", credentials.client_id.trim()),
            ("client_secret", credentials.client_secret.expose()),
            ("actor", "app"),
        ];
        self.post_token_form(
            &form,
            &[credentials.client_secret.expose(), refresh_token.expose()],
        )
        .await
    }

    /// Resolves a valid `actor=app` access token for `(org_id, agent_id)`, proactively refreshing
    /// tokens that are within `config.token_refresh_leeway` of expiry (or already expired) under a
    /// per-`(org_id, agent_id)` singleflight lock and persisting refreshed credentials back into `store`.
    ///
    /// If a proactive refresh fails while the cached token is not yet expired, falls back to the
    /// still-valid cached token so callers (such as `<2s` acks) stay resilient to transient OAuth blips.
    pub async fn get_valid_access_token(
        &self,
        store: &dyn LinearAgentTokenStore,
        org_id: &OrgId,
        agent_id: &AgentId,
        now: DateTime<Utc>,
    ) -> Result<LinearAgentToken, LinearIdentityError> {
        let Some(token) = store.get_token(org_id, agent_id).await? else {
            return Err(LinearIdentityError::TokenNotFound {
                org_id: org_id.clone(),
                agent_id: agent_id.clone(),
            });
        };

        if !token.needs_refresh_at(now, self.config.token_refresh_leeway) {
            return Ok(token);
        }

        let lock = self.per_agent_refresh_lock(org_id, agent_id);
        let _guard = lock.lock().await;

        // Re-read after acquiring the per-agent lock in case a concurrent caller already refreshed.
        let Some(current) = store.get_token(org_id, agent_id).await? else {
            return Err(LinearIdentityError::TokenNotFound {
                org_id: org_id.clone(),
                agent_id: agent_id.clone(),
            });
        };
        if !current.needs_refresh_at(now, self.config.token_refresh_leeway) {
            return Ok(current);
        }

        self.refresh_locked(store, org_id, agent_id, current, now, false)
            .await
    }

    /// Cancellation-safe variant of [`Self::get_valid_access_token`]: runs the singleflight token
    /// refresh and `store.put_token` in a detached Tokio task so dropping the caller's future on a
    /// deadline (such as the `<2s` `AgentSession` ack timeout) never strands a newly rotated refresh
    /// token before it is persisted.
    pub async fn get_valid_access_token_detached(
        &self,
        store: Arc<dyn LinearAgentTokenStore>,
        org_id: OrgId,
        agent_id: AgentId,
        now: DateTime<Utc>,
    ) -> Result<LinearAgentToken, LinearIdentityError> {
        let Some(token) = store.get_token(&org_id, &agent_id).await? else {
            return Err(LinearIdentityError::TokenNotFound { org_id, agent_id });
        };

        if !token.needs_refresh_at(now, self.config.token_refresh_leeway) {
            return Ok(token);
        }

        let client = self.clone();
        let handle = tokio::spawn(async move {
            client
                .get_valid_access_token(store.as_ref(), &org_id, &agent_id, now)
                .await
        });
        handle.await.map_err(|err| {
            LinearIdentityError::Http(format!("OAuth refresh background task failed: {err}"))
        })?
    }

    /// Fast-path token resolution for latency-critical operations (such as `<2s` `AgentSession`
    /// acks): if the cached token is inside `token_refresh_leeway` but still unexpired, kicks off
    /// a detached singleflight refresh in the background and immediately returns the unexpired
    /// cached token so a slow OAuth endpoint cannot exhaust the ack SLA budget. If the cached
    /// token is already expired, awaits the detached singleflight refresh.
    pub async fn get_valid_access_token_for_fast_path(
        &self,
        store: Arc<dyn LinearAgentTokenStore>,
        org_id: OrgId,
        agent_id: AgentId,
        now: DateTime<Utc>,
    ) -> Result<LinearAgentToken, LinearIdentityError> {
        let Some(token) = store.get_token(&org_id, &agent_id).await? else {
            return Err(LinearIdentityError::TokenNotFound { org_id, agent_id });
        };

        if !token.needs_refresh_at(now, self.config.token_refresh_leeway) {
            return Ok(token);
        }

        if !token.is_expired_at(now) {
            // Only spawn a background proactive refresh if no refresh is already in flight for
            // this `(org_id, agent_id)`, preventing FIFO mutex queue buildup behind slow/failing
            // OAuth endpoints that could starve critical expired-token or 401 forced refreshes.
            let lock = self.per_agent_refresh_lock(&org_id, &agent_id);
            if let Ok(owned_guard) = lock.try_lock_owned() {
                let client = self.clone();
                tokio::spawn(async move {
                    let _guard = owned_guard;
                    let refresh_now = now.max(Utc::now());
                    if let Ok(Some(current)) = store.get_token(&org_id, &agent_id).await
                        && current.needs_refresh_at(refresh_now, client.config.token_refresh_leeway)
                    {
                        let _ = client
                            .refresh_locked(
                                store.as_ref(),
                                &org_id,
                                &agent_id,
                                current,
                                refresh_now,
                                false,
                            )
                            .await;
                    }
                });
            }
            return Ok(token);
        }

        self.get_valid_access_token_detached(store, org_id, agent_id, now)
            .await
    }

    /// Forces a cancellation-safe singleflight refresh after Linear rejects a cached token with HTTP
    /// `401` (e.g., revoked `client_credentials` or rotated token). If another concurrent caller has
    /// already replaced `failed_token` in `store`, returns the fresh token without issuing a duplicate
    /// exchange.
    pub async fn force_refresh_access_token_detached(
        &self,
        store: Arc<dyn LinearAgentTokenStore>,
        org_id: OrgId,
        agent_id: AgentId,
        failed_token: OAuthSecret,
    ) -> Result<LinearAgentToken, LinearIdentityError> {
        let client = self.clone();
        let handle = tokio::spawn(async move {
            let lock = client.per_agent_refresh_lock(&org_id, &agent_id);
            let _guard = lock.lock().await;

            let Some(current) = store.get_token(&org_id, &agent_id).await? else {
                return Err(LinearIdentityError::TokenNotFound { org_id, agent_id });
            };
            if current.access_token != failed_token {
                return Ok(current);
            }

            client
                .refresh_locked(
                    store.as_ref(),
                    &org_id,
                    &agent_id,
                    current,
                    Utc::now(),
                    true,
                )
                .await
        });
        handle.await.map_err(|err| {
            LinearIdentityError::Http(format!("OAuth force-refresh background task failed: {err}"))
        })?
    }

    async fn refresh_locked(
        &self,
        store: &dyn LinearAgentTokenStore,
        org_id: &OrgId,
        agent_id: &AgentId,
        current: LinearAgentToken,
        now: DateTime<Utc>,
        force: bool,
    ) -> Result<LinearAgentToken, LinearIdentityError> {
        let creds = store.get_app_credentials(org_id, agent_id).await?;
        let refresh_result = match (creds.as_ref(), current.refresh_token.as_ref()) {
            (Some(app_creds), Some(refresh_tok)) => self
                .refresh_access_token(app_creds, refresh_tok)
                .await
                .map(|mut next| {
                    if next.refresh_token.is_none() {
                        next.refresh_token = Some(refresh_tok.clone());
                    }
                    if next.scopes.is_empty() {
                        next.scopes = current.scopes.clone();
                    }
                    Some(next)
                }),
            (Some(app_creds), None) => self
                .exchange_client_credentials(app_creds, &current.scopes)
                .await
                .map(|mut next| {
                    if next.scopes.is_empty() {
                        next.scopes = current.scopes.clone();
                    }
                    Some(next)
                }),
            (None, _) => Ok(None),
        };

        match refresh_result {
            Ok(Some(next_token)) => {
                let swapped = store
                    .put_token_if_current(
                        org_id,
                        agent_id,
                        &current.access_token,
                        next_token.clone(),
                    )
                    .await?;
                if swapped {
                    Ok(next_token)
                } else if let Some(latest) = store.get_token(org_id, agent_id).await? {
                    // A concurrent re-authorization (e.g. interactive `authorization_code`)
                    // replaced `current` while our refresh RPC was in flight; preserve and return
                    // the newer stored token instead of clobbering it.
                    Ok(latest)
                } else {
                    Err(LinearIdentityError::TokenNotFound {
                        org_id: org_id.clone(),
                        agent_id: agent_id.clone(),
                    })
                }
            }
            Ok(None) => {
                if force {
                    let deleted = store
                        .delete_token_if_current(org_id, agent_id, &current.access_token)
                        .await
                        .unwrap_or(false);
                    if !deleted
                        && let Ok(Some(latest)) = store.get_token(org_id, agent_id).await
                        && latest.access_token != current.access_token
                        && !latest.is_expired_at(now)
                    {
                        return Ok(latest);
                    }
                    return Err(LinearIdentityError::TokenExpired {
                        org_id: org_id.clone(),
                        agent_id: agent_id.clone(),
                    });
                }
                if current.is_expired_at(now) {
                    if let Ok(Some(latest)) = store.get_token(org_id, agent_id).await
                        && latest.access_token != current.access_token
                        && !latest.is_expired_at(now)
                    {
                        return Ok(latest);
                    }
                    return Err(LinearIdentityError::TokenExpired {
                        org_id: org_id.clone(),
                        agent_id: agent_id.clone(),
                    });
                }
                Ok(current)
            }
            Err(err) => {
                if !force && !current.is_expired_at(now) {
                    tracing::warn!(
                        org_id = %org_id,
                        agent_id = %agent_id,
                        error = %err,
                        "proactive Linear OAuth token refresh failed; checking cached token state before fallback"
                    );
                    return match store.get_token(org_id, agent_id).await {
                        Ok(None) => Err(LinearIdentityError::TokenNotFound {
                            org_id: org_id.clone(),
                            agent_id: agent_id.clone(),
                        }),
                        Ok(Some(latest))
                            if latest.access_token != current.access_token
                                && !latest.is_expired_at(now) =>
                        {
                            Ok(latest)
                        }
                        Ok(Some(_)) | Err(_) => Ok(current),
                    };
                }
                if force && is_permanent_oauth_rejection(&err) {
                    let _ = store
                        .delete_token_if_current(org_id, agent_id, &current.access_token)
                        .await;
                }
                if let Ok(Some(latest)) = store.get_token(org_id, agent_id).await
                    && latest.access_token != current.access_token
                    && !latest.is_expired_at(now)
                {
                    return Ok(latest);
                }
                Err(err)
            }
        }
    }

    async fn post_token_form(
        &self,
        form: &[(&str, &str)],
        secrets: &[&str],
    ) -> Result<LinearAgentToken, LinearIdentityError> {
        let mut headers = HeaderMap::new();
        headers.insert(
            CONTENT_TYPE,
            HeaderValue::from_static("application/x-www-form-urlencoded"),
        );
        headers.insert(ACCEPT, HeaderValue::from_static("application/json"));

        let mut response = self
            .client
            .post(&self.config.oauth_token_url)
            .headers(headers)
            .form(form)
            .send()
            .await
            .map_err(|err| LinearIdentityError::OAuthExchange {
                status: None,
                reason: redact_secrets(&err.to_string(), secrets),
            })?;

        let status = response.status().as_u16();
        if (300..400).contains(&status) {
            return Err(LinearIdentityError::OAuthExchange {
                status: Some(status),
                reason: "HTTP redirects are forbidden on OAuth token exchange".to_string(),
            });
        }
        if !(200..300).contains(&status) {
            let body =
                read_bounded_truncating(&mut response, MAX_HTTP_ERROR_BODY_BYTES, secrets).await?;
            let text = String::from_utf8_lossy(&body);
            let snippet = truncate_snippet(&redact_secrets(&text, secrets), 300);
            return Err(LinearIdentityError::OAuthExchange {
                status: Some(status),
                reason: snippet,
            });
        }

        let bytes = Zeroizing::new(
            read_bounded_strict(&mut response, self.config.max_response_bytes, secrets).await?,
        );
        let raw: RawOAuthTokenResponse = serde_json::from_slice(&bytes).map_err(|err| {
            LinearIdentityError::Decode(redact_secrets(&err.to_string(), secrets))
        })?;

        let access_token = OAuthSecret::new_bearer_token(raw.access_token);
        access_token.validate_non_empty("access_token")?;
        let refresh_token = raw
            .refresh_token
            .filter(|s| !s.trim().is_empty())
            .map(OAuthSecret::new_secret);
        if let Some(ref rt) = refresh_token {
            rt.validate_non_empty("refresh_token")?;
        }

        let obtained_at = Utc::now();
        let expires_at = match raw.expires_in {
            Some(secs) if secs <= 0 => {
                return Err(LinearIdentityError::Decode(
                    "OAuth token response contained non-positive `expires_in`".to_string(),
                ));
            }
            Some(secs) => {
                let delta = ChronoDuration::try_seconds(secs).ok_or_else(|| {
                    LinearIdentityError::Decode(
                        "OAuth token response `expires_in` exceeded duration bounds".to_string(),
                    )
                })?;
                let computed = obtained_at.checked_add_signed(delta).ok_or_else(|| {
                    LinearIdentityError::Decode(
                        "OAuth token response `expires_in` overflowed timestamp range".to_string(),
                    )
                })?;
                Some(computed)
            }
            None => None,
        };
        let scopes = raw
            .scope
            .map(|s| {
                s.split(|c: char| c == ',' || c.is_ascii_whitespace())
                    .map(str::trim)
                    .filter(|part| !part.is_empty())
                    .map(str::to_string)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let token_type = raw
            .token_type
            .map(|t| t.trim().to_string())
            .filter(|t| !t.is_empty())
            .unwrap_or_else(|| "Bearer".to_string());

        Ok(LinearAgentToken {
            access_token,
            refresh_token,
            token_type,
            scopes,
            expires_at,
            actor_mode: "app".to_string(),
            obtained_at,
        })
    }
}

fn is_permanent_oauth_rejection(err: &LinearIdentityError) -> bool {
    match err {
        LinearIdentityError::OAuthExchange {
            status: Some(401), ..
        } => true,
        LinearIdentityError::OAuthExchange {
            status: Some(400 | 403),
            reason,
        } => {
            let lower = reason.to_ascii_lowercase();
            lower.contains("invalid_grant")
                || lower.contains("invalid_client")
                || lower.contains("unauthorized_client")
                || lower.contains("invalid_token")
        }
        _ => false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn oauth_secrets_and_tokens_never_leak_in_debug() {
        let secret = OAuthSecret::new_secret("lin_client_secret_xyz");
        let access = OAuthSecret::new_bearer_token("Bearer lin_oauth_secret_abc");
        let refresh = OAuthSecret::new_secret("lin_refresh_secret_def");

        assert_eq!(access.expose(), "lin_oauth_secret_abc");
        assert_eq!(format!("{secret:?}"), "[REDACTED]");

        let creds = LinearOAuthAppCredentials {
            client_id: "client_1".into(),
            client_secret: secret,
            redirect_uri: Some("https://app.example.com/callback".into()),
        };
        let creds_dbg = format!("{creds:?}");
        assert!(!creds_dbg.contains("lin_client_secret_xyz"));
        assert!(creds_dbg.contains("[REDACTED]"));

        let token = LinearAgentToken::new(
            access,
            Some(refresh),
            vec!["read".into(), "write".into()],
            Some(Utc::now() + ChronoDuration::hours(1)),
            Utc::now(),
        );
        let tok_dbg = format!("{token:?}");
        assert!(!tok_dbg.contains("lin_oauth_secret_abc"));
        assert!(!tok_dbg.contains("lin_refresh_secret_def"));
        assert!(tok_dbg.contains("[REDACTED]"));
    }

    #[test]
    fn authorize_url_sets_actor_app_and_scopes() {
        let client = LinearOAuthClient::new(LinearIdentitiesConfig::default()).unwrap();
        let url = client
            .build_authorize_url(
                "client_demo",
                "https://dispatch.example.com/oauth/callback",
                &["read".into(), "write".into(), "app:assignable".into()],
                "csrf-state-123",
            )
            .unwrap();
        let query: HashMap<String, String> = url.query_pairs().into_owned().collect();
        assert_eq!(query.get("actor").map(String::as_str), Some("app"));
        assert_eq!(query.get("response_type").map(String::as_str), Some("code"));
        assert_eq!(
            query.get("client_id").map(String::as_str),
            Some("client_demo")
        );
        assert_eq!(
            query.get("scope").map(String::as_str),
            Some("read,write,app:assignable")
        );
    }

    #[test]
    fn needs_refresh_at_handles_extreme_leeway_without_panic_or_zero_collapse() {
        let now = Utc::now();
        let token = LinearAgentToken::new(
            OAuthSecret::new_bearer_token("lin_oauth_leeway_test"),
            None,
            vec!["read".into()],
            Some(now + ChronoDuration::hours(1)),
            now,
        );
        // `Duration::MAX` exceeds `chrono::Duration::from_std` bounds and must return `true`
        // rather than silently collapsing to 0s.
        assert!(ChronoDuration::from_std(Duration::MAX).is_err());
        assert!(token.needs_refresh_at(now, Duration::MAX));
        // Leeway that fits in `chrono::Duration` yet overflows `DateTime<Utc>::MAX_UTC` must
        // exercise the `checked_add_signed => None` path without panicking.
        let overflow_leeway = Duration::from_secs(10_000_000_000_000);
        let overflow_chrono =
            ChronoDuration::from_std(overflow_leeway).expect("must fit chrono::Duration");
        assert!(
            now.checked_add_signed(overflow_chrono).is_none(),
            "leeway must overflow DateTime<Utc>::MAX_UTC"
        );
        assert!(token.needs_refresh_at(now, overflow_leeway));
        // Normal leeway behavior remains exact.
        assert!(!token.needs_refresh_at(now, Duration::from_secs(120)));
        assert!(token.needs_refresh_at(now, Duration::from_secs(3600)));

        let non_expiring = LinearAgentToken::new(
            OAuthSecret::new_bearer_token("lin_oauth_no_exp"),
            None,
            vec!["read".into()],
            None,
            now,
        );
        assert!(!non_expiring.needs_refresh_at(now, Duration::MAX));
    }
}
