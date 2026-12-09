//! Axum HTTP handlers for Web OIDC + PKCE sessions, Tauri/Android desktop PKCE exchange,
//! owner identity/logout, revocable worker token management, and worker principal verification.

use axum::Json;
use axum::extract::{Path, Query, State};
use axum::http::header::{CACHE_CONTROL, LOCATION, PRAGMA, REFERRER_POLICY, SET_COOKIE};
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use dispatch_core::{AgentId, CredentialId, OrgId};
use serde::{Deserialize, Serialize};

use crate::AppState;

use super::extractors::{OwnerPrincipal, WorkerPrincipal, extract_unique_cookie};
use super::session::SessionKind;
use super::{AuthError, OIDC_TX_COOKIE_NAME};

#[derive(Deserialize)]
pub struct OidcCallbackQuery {
    pub code: Option<String>,
    pub state: Option<String>,
    pub error: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct OwnerMeResponse {
    pub subject: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    pub session_id: String,
    pub auth_method: SessionKind,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct LogoutResponse {
    pub revoked: bool,
}

#[derive(Serialize)]
pub struct DesktopStartResponse {
    pub authorization_url: String,
    pub state: String,
    pub flow_verifier: String,
    pub expires_at: DateTime<Utc>,
}

#[derive(Deserialize)]
pub struct DesktopExchangeRequest {
    pub code: String,
    pub state: String,
    pub flow_verifier: String,
}

#[derive(Debug, Serialize)]
pub struct DesktopOwnerSummary {
    pub subject: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub email: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
}

#[derive(Serialize)]
pub struct DesktopExchangeResponse {
    pub access_token: String,
    pub token_type: &'static str,
    pub session_id: String,
    pub expires_at: DateTime<Utc>,
    pub owner: DesktopOwnerSummary,
}

#[derive(Debug, Deserialize)]
pub struct IssueWorkerTokenRequest {
    pub org_id: OrgId,
    pub agent_id: AgentId,
    #[serde(default)]
    pub label: Option<String>,
    #[serde(default)]
    pub ttl_secs: Option<i64>,
}

#[derive(Serialize)]
pub struct IssueWorkerTokenResponse {
    pub token_id: CredentialId,
    pub org_id: OrgId,
    pub agent_id: AgentId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub bearer_token: String,
    pub token_type: &'static str,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Serialize)]
pub struct RevokeWorkerTokenResponse {
    pub token_id: CredentialId,
    pub revoked: bool,
}

#[derive(Debug, Serialize)]
pub struct WorkerMeResponse {
    pub token_id: CredentialId,
    pub org_id: OrgId,
    pub agent_id: AgentId,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub expires_at: DateTime<Utc>,
}

/// `GET /api/v1/auth/login` — starts a browser OIDC + PKCE (S256) flow and redirects to the IdP.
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
pub async fn web_callback(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(query): Query<OidcCallbackQuery>,
) -> Result<Response, AuthError> {
    if query.error.is_some() {
        if let Some(state_param) = query.state.as_deref() {
            state.auth.discard_pending_state(state_param).await;
        }
        return Err(AuthError::OidcFailed);
    }

    let code = query
        .code
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or(AuthError::InvalidCallback)?;
    let state_param = query
        .state
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or(AuthError::InvalidCallback)?;

    let tx_cookie =
        extract_unique_cookie(&headers, OIDC_TX_COOKIE_NAME)?.ok_or(AuthError::InvalidCallback)?;

    let issued = state
        .auth
        .complete_web_callback(code, state_param, &tx_cookie)
        .await?;

    let session_cookie = state
        .auth
        .build_session_cookie(issued.session_token.expose())?;
    let csrf_cookie = state.auth.build_csrf_cookie(issued.csrf_token.expose())?;
    let clear_tx_cookie = state.auth.build_clear_oidc_tx_cookie();

    let redirect_target = state.auth.post_login_redirect_url()?;
    let location = HeaderValue::from_str(&redirect_target).map_err(|_| AuthError::Internal)?;

    let mut response = StatusCode::SEE_OTHER.into_response();
    let resp_headers = response.headers_mut();
    resp_headers.insert(LOCATION, location);
    resp_headers.append(
        SET_COOKIE,
        HeaderValue::from_str(&session_cookie).map_err(|_| AuthError::Internal)?,
    );
    resp_headers.append(
        SET_COOKIE,
        HeaderValue::from_str(&csrf_cookie).map_err(|_| AuthError::Internal)?,
    );
    resp_headers.append(
        SET_COOKIE,
        HeaderValue::from_str(&clear_tx_cookie).map_err(|_| AuthError::Internal)?,
    );
    resp_headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    resp_headers.insert(PRAGMA, HeaderValue::from_static("no-cache"));
    resp_headers.insert(REFERRER_POLICY, HeaderValue::from_static("no-referrer"));
    Ok(response)
}

/// `POST /api/v1/auth/desktop/start` — initiates a native Tauri/Android system-browser PKCE
/// flow targeting `OIDC_DESKTOP_REDIRECT_URI` (e.g. `dispatch://auth/callback`).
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
pub async fn desktop_exchange(
    State(state): State<AppState>,
    Json(payload): Json<DesktopExchangeRequest>,
) -> Result<Response, AuthError> {
    let code = payload.code.trim();
    let state_param = payload.state.trim();
    let flow_verifier = payload.flow_verifier.trim();
    if code.is_empty() || state_param.is_empty() || flow_verifier.is_empty() {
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

/// `POST /api/v1/auth/logout` — revokes the active owner session and clears browser cookies.
///
/// Cookie-authenticated requests are automatically CSRF-verified by [`OwnerPrincipal`].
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
pub async fn issue_worker_token(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    Json(payload): Json<IssueWorkerTokenRequest>,
) -> Result<Response, AuthError> {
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
pub async fn revoke_worker_token(
    State(state): State<AppState>,
    _owner: OwnerPrincipal,
    Path(raw_token_id): Path<String>,
) -> Result<Response, AuthError> {
    let token_id = CredentialId::new(raw_token_id).map_err(|_| AuthError::BadRequest)?;
    let revoked = state.auth.revoke_worker_token(&token_id).await?;
    Ok(no_store_json(
        StatusCode::OK,
        RevokeWorkerTokenResponse { token_id, revoked },
    ))
}

/// `GET /api/v1/worker/me` — worker-only endpoint confirming `WorkerPrincipal` authentication.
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

fn no_store_json<T: Serialize>(status: StatusCode, body: T) -> Response {
    let mut response = (status, Json(body)).into_response();
    let headers = response.headers_mut();
    headers.insert(CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(PRAGMA, HeaderValue::from_static("no-cache"));
    response
}
