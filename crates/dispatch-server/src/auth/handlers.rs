//! Axum HTTP handlers for Web OIDC + PKCE sessions, Tauri/Android desktop PKCE exchange,
//! owner identity/CSRF/logout, revocable worker token management, and worker principal verification.

use axum::Json;
use axum::extract::rejection::{JsonRejection, PathRejection, QueryRejection};
use axum::extract::{Path, Query, State};
use axum::http::header::{CACHE_CONTROL, LOCATION, PRAGMA, REFERRER_POLICY, SET_COOKIE};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, CredentialId, OrgId};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};

use crate::AppState;

use super::extractors::{OwnerPrincipal, WorkerPrincipal, extract_unique_cookie};
use super::session::SessionKind;
use super::{AuthError, ErrorResponse, OIDC_TX_COOKIE_NAME, SESSION_COOKIE_NAME};

const MAX_AUTH_CODE_LEN: usize = 2048;
const MAX_OIDC_STATE_LEN: usize = 256;
const MAX_FLOW_VERIFIER_LEN: usize = 256;
const MAX_TX_COOKIE_LEN: usize = 256;

/// Query parameters received from the OIDC identity provider on web login callback.
#[derive(Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct OidcCallbackQuery {
    /// Authorization code returned by the identity provider.
    pub code: Option<String>,
    /// Opaque anti-CSRF state value issued during `/api/v1/auth/login`.
    pub state: Option<String>,
    /// OAuth 2.0 / OIDC error code if the identity provider rejected authentication.
    pub error: Option<String>,
}

/// Summary of the currently authenticated owner session.
#[derive(Debug, Serialize, ToSchema)]
pub struct OwnerMeResponse {
    pub subject: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub email: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub name: Option<String>,
    pub session_id: String,
    pub auth_method: SessionKind,
    pub expires_at: DateTime<Utc>,
}

/// Session-bound CSRF token returned for browser cookie sessions.
#[derive(Serialize, ToSchema)]
pub struct CsrfTokenResponse {
    pub csrf_token: String,
}

/// Confirmation returned when revoking the active owner session.
#[derive(Debug, Serialize, ToSchema)]
pub struct LogoutResponse {
    pub revoked: bool,
}

/// Parameters returned to initiate a native desktop or mobile OIDC + PKCE login flow.
#[derive(Serialize, ToSchema)]
pub struct DesktopStartResponse {
    pub authorization_url: String,
    pub state: String,
    pub flow_verifier: String,
    pub expires_at: DateTime<Utc>,
}

/// Payload submitted by a native desktop or mobile client to exchange an OIDC authorization code.
#[derive(Deserialize, ToSchema)]
pub struct DesktopExchangeRequest {
    pub code: String,
    pub state: String,
    pub flow_verifier: String,
}

/// Identity claims summary for the authenticated owner on native exchange.
#[derive(Debug, Serialize, ToSchema)]
pub struct DesktopOwnerSummary {
    pub subject: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub email: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub name: Option<String>,
}

/// Issued native owner bearer token and session metadata.
#[derive(Serialize, ToSchema)]
pub struct DesktopExchangeResponse {
    pub access_token: String,
    pub token_type: &'static str,
    pub session_id: String,
    pub expires_at: DateTime<Utc>,
    pub owner: DesktopOwnerSummary,
}

/// Request payload to issue a revocable worker bearer token bound to an organization and agent.
#[derive(Debug, Deserialize, ToSchema)]
pub struct IssueWorkerTokenRequest {
    pub org_id: OrgId,
    pub agent_id: AgentId,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    #[schema(minimum = 1)]
    pub ttl_secs: Option<i64>,
}

/// One-time response containing the newly issued worker bearer token and its metadata.
#[derive(Serialize, ToSchema)]
pub struct IssueWorkerTokenResponse {
    pub token_id: CredentialId,
    pub org_id: OrgId,
    pub agent_id: AgentId,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub label: Option<String>,
    pub bearer_token: String,
    pub token_type: &'static str,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

/// Confirmation returned after revoking a worker bearer token.
#[derive(Debug, Serialize, ToSchema)]
pub struct RevokeWorkerTokenResponse {
    pub token_id: CredentialId,
    pub revoked: bool,
}

/// Authenticated worker principal metadata returned by `/api/v1/worker/me`.
#[derive(Debug, Serialize, ToSchema)]
pub struct WorkerMeResponse {
    pub token_id: CredentialId,
    pub org_id: OrgId,
    pub agent_id: AgentId,
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(nullable = false)]
    pub label: Option<String>,
    pub expires_at: DateTime<Utc>,
}

/// `GET /api/v1/auth/login` — starts a browser OIDC + PKCE (S256) flow and redirects to the IdP.
#[utoipa::path(
    get,
    path = "/api/v1/auth/login",
    tag = "auth",
    responses(
        (
            status = 302,
            description = "Redirects to the OIDC identity provider authorization URL and sets the login-binding transaction cookie.",
            headers(
                ("Location" = String, description = "OIDC identity provider authorization URL"),
                ("Set-Cookie" = String, description = "HttpOnly OIDC login transaction binding cookie")
            )
        ),
        (status = 429, description = "Too many pending authentication flows", body = ErrorResponse),
        (status = 503, description = "OIDC authentication unavailable or insecure deployment", body = ErrorResponse)
    )
)]
pub async fn web_login(State(state): State<AppState>) -> Result<Response, AuthError> {
    let started = state.auth.start_web_login().await?;
    let tx_cookie = state
        .auth
        .build_oidc_tx_cookie(started.tx_cookie.expose())?;

    let location = HeaderValue::from_str(started.authorization_url.as_str())
        .map_err(|_| AuthError::Internal)?;
    let set_cookie = HeaderValue::from_str(&tx_cookie).map_err(|_| AuthError::Internal)?;

    let mut response = StatusCode::FOUND.into_response();
    let headers = response.headers_mut();
    headers.insert(LOCATION, location);
    headers.append(SET_COOKIE, set_cookie);
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(PRAGMA, HeaderValue::from_static("no-cache"));
    Ok(response)
}

/// `GET /api/v1/auth/callback` — completes Web OIDC + PKCE login, verifies ID token + nonce +
/// `OIDC_ALLOWED_SUBJECT`, creates a server-side session, and sets `HttpOnly; SameSite=Strict`
/// session cookies.
#[utoipa::path(
    get,
    path = "/api/v1/auth/callback",
    tag = "auth",
    params(OidcCallbackQuery),
    responses(
        (
            status = 303,
            description = "Redirects to the configured web application origin after setting session and CSRF cookies.",
            headers(
                ("Location" = String, description = "Post-login web application URL"),
                ("Set-Cookie" = String, description = "Session, CSRF, and cleared transaction cookies")
            )
        ),
        (status = 400, description = "Invalid or expired OIDC callback parameters", body = ErrorResponse),
        (status = 401, description = "OIDC identity verification failed", body = ErrorResponse),
        (status = 403, description = "Authenticated subject is not permitted", body = ErrorResponse),
        (status = 503, description = "OIDC authentication unavailable or insecure deployment", body = ErrorResponse)
    )
)]
pub async fn web_callback(
    State(state): State<AppState>,
    headers: HeaderMap,
    query: Result<Query<OidcCallbackQuery>, QueryRejection>,
) -> Response {
    let Ok(Query(query)) = query else {
        return AuthError::InvalidCallback.into_response();
    };
    let raw_tx_cookie = match extract_unique_cookie(&headers, OIDC_TX_COOKIE_NAME) {
        Ok(cookie) => cookie,
        Err(_) => return AuthError::InvalidCallback.into_response(),
    };

    if query.error.is_some() {
        let mut cleared = false;
        if let Some(state_param) = query
            .state
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty() && s.len() <= MAX_OIDC_STATE_LEN)
            && let Some(tx_cookie) = raw_tx_cookie
                .as_deref()
                .filter(|s| !s.is_empty() && s.len() <= MAX_TX_COOKIE_LEN)
        {
            cleared = state
                .auth
                .discard_bound_web_state(state_param, tx_cookie)
                .await;
        }
        let mut response = AuthError::OidcFailed.into_response();
        if cleared {
            append_clear_tx_cookie(&mut response, &state);
        }
        return response;
    }

    let Some(code) = query
        .code
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= MAX_AUTH_CODE_LEN)
    else {
        return AuthError::InvalidCallback.into_response();
    };
    let Some(state_param) = query
        .state
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= MAX_OIDC_STATE_LEN)
    else {
        return AuthError::InvalidCallback.into_response();
    };
    let Some(tx_cookie) = raw_tx_cookie
        .as_deref()
        .filter(|s| !s.is_empty() && s.len() <= MAX_TX_COOKIE_LEN)
    else {
        return AuthError::InvalidCallback.into_response();
    };

    let issued = match state
        .auth
        .complete_web_callback(code, state_param, tx_cookie)
        .await
    {
        Ok(issued) => issued,
        Err(err) => {
            let should_clear_tx = !matches!(
                err,
                AuthError::InvalidCallback | AuthError::InsecureDeployment
            );
            let mut response = err.into_response();
            if should_clear_tx {
                append_clear_tx_cookie(&mut response, &state);
            }
            return response;
        }
    };

    let session_cookie = match state
        .auth
        .build_session_cookie(issued.session_token.expose())
    {
        Ok(cookie) => cookie,
        Err(err) => return err.into_response(),
    };
    let csrf_cookie = match state.auth.build_csrf_cookie(issued.csrf_token.expose()) {
        Ok(cookie) => cookie,
        Err(err) => return err.into_response(),
    };
    let clear_tx_cookie = state.auth.build_clear_oidc_tx_cookie();

    let redirect_target = match state.auth.post_login_redirect_url() {
        Ok(url) => url,
        Err(err) => return err.into_response(),
    };
    let Ok(location) = HeaderValue::from_str(&redirect_target) else {
        return AuthError::Internal.into_response();
    };
    let Ok(session_hdr) = HeaderValue::from_str(&session_cookie) else {
        return AuthError::Internal.into_response();
    };
    let Ok(csrf_hdr) = HeaderValue::from_str(&csrf_cookie) else {
        return AuthError::Internal.into_response();
    };
    let Ok(clear_tx_hdr) = HeaderValue::from_str(&clear_tx_cookie) else {
        return AuthError::Internal.into_response();
    };

    let mut response = StatusCode::SEE_OTHER.into_response();
    let resp_headers = response.headers_mut();
    resp_headers.insert(LOCATION, location);
    resp_headers.append(SET_COOKIE, session_hdr);
    resp_headers.append(SET_COOKIE, csrf_hdr);
    resp_headers.append(SET_COOKIE, clear_tx_hdr);
    resp_headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp_headers.insert(PRAGMA, HeaderValue::from_static("no-cache"));
    resp_headers.insert(REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
    response
}

/// `POST /api/v1/auth/desktop/start` — initiates a native Tauri/Android system-browser PKCE
/// flow targeting `OIDC_DESKTOP_REDIRECT_URI` (e.g. `dispatch://auth/callback`).
#[utoipa::path(
    post,
    path = "/api/v1/auth/desktop/start",
    tag = "auth",
    responses(
        (status = 200, description = "Native PKCE authorization flow initialized", body = DesktopStartResponse),
        (status = 429, description = "Too many pending authentication flows", body = ErrorResponse),
        (status = 503, description = "OIDC authentication unavailable or insecure deployment", body = ErrorResponse)
    )
)]
pub async fn desktop_start(State(state): State<AppState>) -> Result<Response, AuthError> {
    let started = state.auth.start_desktop_login().await?;
    let body = DesktopStartResponse {
        authorization_url: started.authorization_url.into(),
        state: started.state,
        flow_verifier: started.flow_verifier.expose().to_string(),
        expires_at: started.expires_at,
    };
    Ok(no_store_json(StatusCode::OK, body))
}

/// `POST /api/v1/auth/desktop/exchange` — exchanges a native/desktop authorization code + state +
/// one-time `flow_verifier` for a revocable owner bearer token.
#[utoipa::path(
    post,
    path = "/api/v1/auth/desktop/exchange",
    tag = "auth",
    request_body = DesktopExchangeRequest,
    responses(
        (status = 200, description = "Native owner bearer token issued", body = DesktopExchangeResponse),
        (status = 400, description = "Invalid request payload or expired callback flow", body = ErrorResponse),
        (status = 401, description = "OIDC identity verification failed", body = ErrorResponse),
        (status = 403, description = "Authenticated subject is not permitted", body = ErrorResponse),
        (status = 503, description = "OIDC authentication unavailable or insecure deployment", body = ErrorResponse)
    )
)]
pub async fn desktop_exchange(
    State(state): State<AppState>,
    payload: Result<Json<DesktopExchangeRequest>, JsonRejection>,
) -> Result<Response, AuthError> {
    let Json(payload) = payload.map_err(|_| AuthError::BadRequest)?;
    let code = payload.code.trim();
    let state_param = payload.state.trim();
    let flow_verifier = payload.flow_verifier.trim();
    if code.is_empty()
        || code.len() > MAX_AUTH_CODE_LEN
        || state_param.is_empty()
        || state_param.len() > MAX_OIDC_STATE_LEN
        || flow_verifier.is_empty()
        || flow_verifier.len() > MAX_FLOW_VERIFIER_LEN
    {
        return Err(AuthError::InvalidCallback);
    }

    let issued = state
        .auth
        .complete_desktop_exchange(code, state_param, flow_verifier)
        .await?;

    let body = DesktopExchangeResponse {
        access_token: issued.bearer_token.expose().to_string(),
        token_type: "Bearer",
        session_id: issued.session.session_id,
        expires_at: issued.session.expires_at,
        owner: DesktopOwnerSummary {
            subject: issued.session.subject,
            email: issued.session.email,
            name: issued.session.name,
        },
    };
    Ok(no_store_json(StatusCode::OK, body))
}

/// `GET /api/v1/auth/me` — returns the authenticated owner summary without leaking secrets.
#[utoipa::path(
    get,
    path = "/api/v1/auth/me",
    tag = "auth",
    security(
        ("owner_cookie" = []),
        ("owner_bearer" = [])
    ),
    responses(
        (status = 200, description = "Authenticated owner session summary", body = OwnerMeResponse),
        (status = 401, description = "Authentication required", body = ErrorResponse)
    )
)]
pub async fn auth_me(owner: OwnerPrincipal) -> Response {
    no_store_json(
        StatusCode::OK,
        OwnerMeResponse {
            subject: owner.subject,
            email: owner.email,
            name: owner.name,
            session_id: owner.session_id,
            auth_method: owner.kind,
            expires_at: owner.expires_at,
        },
    )
}

/// `GET /api/v1/auth/csrf` — safely and idempotently returns the session-bound CSRF token
/// for an active `WebCookie` owner session without mutating session state (CORS-restricted to
/// configured `DISPATCH_WEB_ORIGIN` origins so split-host same-site frontends and concurrent
/// browser tabs can retrieve the token without invalidating each other).
#[utoipa::path(
    get,
    path = "/api/v1/auth/csrf",
    tag = "auth",
    security(
        ("owner_cookie" = [])
    ),
    responses(
        (status = 200, description = "Session-bound CSRF token for browser cookie requests", body = CsrfTokenResponse),
        (status = 400, description = "CSRF tokens are only issued for browser cookie sessions", body = ErrorResponse),
        (status = 401, description = "Authentication required", body = ErrorResponse)
    )
)]
pub async fn auth_csrf(
    State(state): State<AppState>,
    headers: HeaderMap,
    owner: OwnerPrincipal,
) -> Result<Response, AuthError> {
    if owner.kind != SessionKind::WebCookie {
        return Err(AuthError::BadRequest);
    }
    let raw_session_cookie =
        extract_unique_cookie(&headers, SESSION_COOKIE_NAME)?.ok_or(AuthError::Unauthorized)?;
    let csrf_token = state
        .auth
        .web_csrf_token_for_cookie(&raw_session_cookie)
        .await?;

    Ok(no_store_json(
        StatusCode::OK,
        CsrfTokenResponse {
            csrf_token: csrf_token.expose().to_string(),
        },
    ))
}

/// `POST /api/v1/auth/logout` — revokes the active owner session and clears browser cookies.
///
/// Cookie-authenticated requests are automatically CSRF-verified by [`OwnerPrincipal`].
#[utoipa::path(
    post,
    path = "/api/v1/auth/logout",
    tag = "auth",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    responses(
        (
            status = 200,
            description = "Active owner session revoked; clears browser session and CSRF cookies when authenticated via web cookie.",
            body = LogoutResponse,
            headers(
                ("Set-Cookie" = String, description = "Cleared session and CSRF cookies for browser cookie sessions")
            )
        ),
        (status = 401, description = "Authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse)
    )
)]
pub async fn auth_logout(
    State(state): State<AppState>,
    owner: OwnerPrincipal,
) -> Result<Response, AuthError> {
    let revoked = state.auth.revoke_owner_session(&owner.session_id).await?;
    let mut response = no_store_json(StatusCode::OK, LogoutResponse { revoked });

    if owner.kind == SessionKind::WebCookie {
        let clear_session = state.auth.build_clear_session_cookie();
        let clear_csrf = state.auth.build_clear_csrf_cookie();
        let headers = response.headers_mut();
        headers.append(
            SET_COOKIE,
            HeaderValue::from_str(&clear_session).map_err(|_| AuthError::Internal)?,
        );
        headers.append(
            SET_COOKIE,
            HeaderValue::from_str(&clear_csrf).map_err(|_| AuthError::Internal)?,
        );
    }

    Ok(response)
}

/// `POST /api/v1/auth/worker-tokens` — owner-only endpoint issuing a revocable worker bearer token.
#[utoipa::path(
    post,
    path = "/api/v1/auth/worker-tokens",
    tag = "auth",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    request_body = IssueWorkerTokenRequest,
    responses(
        (status = 201, description = "Revocable worker bearer token issued", body = IssueWorkerTokenResponse),
        (status = 400, description = "Invalid worker token parameters or unknown organization/agent reference", body = ErrorResponse),
        (status = 401, description = "Authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse)
    )
)]
pub async fn issue_worker_token(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    payload: Result<Json<IssueWorkerTokenRequest>, JsonRejection>,
) -> Result<Response, AuthError> {
    let Json(payload) = payload.map_err(|_| AuthError::BadRequest)?;
    let issued = state
        .auth
        .issue_worker_token(
            payload.org_id,
            payload.agent_id,
            payload.label,
            payload.ttl_secs,
        )
        .await?;

    let body = IssueWorkerTokenResponse {
        token_id: issued.record.token_id,
        org_id: issued.record.org_id,
        agent_id: issued.record.agent_id,
        label: issued.record.label,
        bearer_token: issued.bearer_token.expose().to_string(),
        token_type: "Bearer",
        created_at: issued.record.created_at,
        expires_at: issued.record.expires_at,
    };
    Ok(no_store_json(StatusCode::CREATED, body))
}

/// `POST /api/v1/auth/worker-tokens/{token_id}/revoke` — owner-only immediate worker token revocation.
#[utoipa::path(
    post,
    path = "/api/v1/auth/worker-tokens/{token_id}/revoke",
    tag = "auth",
    security(
        ("owner_cookie" = [], "csrf_token" = []),
        ("owner_bearer" = [])
    ),
    params(
        ("token_id" = CredentialId, Path, description = "Worker token credential identifier to revoke")
    ),
    responses(
        (status = 200, description = "Worker token revocation status", body = RevokeWorkerTokenResponse),
        (status = 400, description = "Invalid worker token credential identifier", body = ErrorResponse),
        (status = 401, description = "Authentication required", body = ErrorResponse),
        (status = 403, description = "CSRF verification failed", body = ErrorResponse)
    )
)]
pub async fn revoke_worker_token(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    path: Result<Path<String>, PathRejection>,
) -> Result<Response, AuthError> {
    let Path(raw_token_id) = path.map_err(|_| AuthError::BadRequest)?;
    let token_id = CredentialId::new(raw_token_id).map_err(|_| AuthError::BadRequest)?;
    let revoked = state.auth.revoke_worker_token(&token_id).await?;
    Ok(no_store_json(
        StatusCode::OK,
        RevokeWorkerTokenResponse { token_id, revoked },
    ))
}

/// `GET /api/v1/worker/me` — worker-only endpoint confirming `WorkerPrincipal` authentication.
#[utoipa::path(
    get,
    path = "/api/v1/worker/me",
    tag = "worker",
    security(
        ("worker_bearer" = [])
    ),
    responses(
        (status = 200, description = "Authenticated worker token principal metadata", body = WorkerMeResponse),
        (status = 401, description = "Worker bearer authentication required", body = ErrorResponse)
    )
)]
pub async fn worker_me(worker: WorkerPrincipal) -> Response {
    no_store_json(
        StatusCode::OK,
        WorkerMeResponse {
            token_id: worker.token_id,
            org_id: worker.org_id,
            agent_id: worker.agent_id,
            label: worker.label,
            expires_at: worker.expires_at,
        },
    )
}

fn append_clear_tx_cookie(response: &mut Response, state: &AppState) {
    let clear_tx_cookie = state.auth.build_clear_oidc_tx_cookie();
    if let Ok(hdr) = HeaderValue::from_str(&clear_tx_cookie) {
        response.headers_mut().append(SET_COOKIE, hdr);
    }
}

fn no_store_json<T: Serialize>(status: StatusCode, body: T) -> Response {
    let mut response = (status, Json(body)).into_response();
    let headers = response.headers_mut();
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(PRAGMA, HeaderValue::from_static("no-cache"));
    response
}
