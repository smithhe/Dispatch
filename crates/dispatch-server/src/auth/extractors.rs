//! Distinct Axum principal extractors enforcing strict owner vs. worker boundary separation
//! and automatic CSRF defense on cookie-authenticated state-changing requests.

use axum::extract::FromRequestParts;
use axum::http::request::Parts;
use axum::http::{HeaderMap, Method, header};
use chrono::{DateTime, Utc};
use cookie::Cookie;
use dispatch_core::config::canonicalize_strict_origin;
use dispatch_core::{AgentId, ChatSessionId, ChatTurnId, CredentialId, OrgId, RoomId, RoomTurnId};

use crate::AppState;

use super::crypto::{constant_time_eq_digest, hash_csrf_token};
use super::session::SessionKind;
use super::{AuthError, CSRF_HEADER_NAME, SESSION_COOKIE_NAME};

/// Authenticated single-owner principal extracted from either a web `HttpOnly` session cookie
/// (with CSRF protection enforced on non-safe methods) or a native desktop/mobile owner bearer token.
///
/// Worker bearer tokens can NEVER produce an [`OwnerPrincipal`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnerPrincipal {
    pub session_id: String,
    pub subject: String,
    pub email: Option<String>,
    pub name: Option<String>,
    pub kind: SessionKind,
    pub expires_at: DateTime<Utc>,
}

/// Authenticated worker principal for `dispatch-mcp` agents.
///
/// Owner web cookies and owner native bearer tokens can NEVER produce a [`WorkerPrincipal`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerPrincipal {
    pub token_id: CredentialId,
    pub org_id: OrgId,
    pub agent_id: AgentId,
    pub label: Option<String>,
    /// When set, this token is strictly restricted to a single active comms room turn
    /// (allowing only room-scoped comms actions for this room; all `/api/v1/worker/tasks/*`
    /// endpoints and `open_agent_room` return `403 Forbidden`).
    pub comms_room_id: Option<RoomId>,
    /// Specific comms turn bound to this ephemeral room token, when room-scoped.
    pub comms_turn_id: Option<RoomTurnId>,
    /// When set, this token is cryptographically bound to a single interactive `/chat` session turn.
    pub chat_session_id: Option<ChatSessionId>,
    /// Specific `/chat` turn bound to this ephemeral chat token, when chat-scoped.
    pub chat_turn_id: Option<ChatTurnId>,
    pub expires_at: DateTime<Utc>,
}

impl WorkerPrincipal {
    /// Returns `true` when this worker token is strictly scoped to a single comms room turn.
    pub fn is_comms_room_scoped(&self) -> bool {
        self.comms_room_id.is_some()
    }

    /// Returns `true` when this worker token is scoped to a single interactive `/chat` turn.
    pub fn is_chat_scoped(&self) -> bool {
        self.chat_session_id.is_some()
    }

    /// Verifies that if this token is room-scoped, it matches `room_id`.
    pub fn allows_comms_room(&self, room_id: &RoomId) -> bool {
        match &self.comms_room_id {
            Some(bound) => bound == room_id,
            None => true,
        }
    }

    /// Verifies that if this token is chat-scoped, it matches `session_id`.
    pub fn allows_chat_session(&self, session_id: &ChatSessionId) -> bool {
        match &self.chat_session_id {
            Some(bound) => bound == session_id,
            None => true,
        }
    }
}

impl FromRequestParts<AppState> for OwnerPrincipal {
    type Rejection = AuthError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        // If an `Authorization` header is present, authenticate strictly as a native owner
        // bearer token and NEVER fall back to ambient browser cookies (prevents principal
        // confusion when a worker token is sent alongside cookies).
        let auth_headers: Vec<_> = parts
            .headers
            .get_all(header::AUTHORIZATION)
            .iter()
            .collect();
        if !auth_headers.is_empty() {
            let bearer = extract_single_bearer_token(&parts.headers)?;
            let session = state.auth.authenticate_native_owner_token(&bearer).await?;
            return Ok(OwnerPrincipal {
                session_id: session.session_id,
                subject: session.subject,
                email: session.email,
                name: session.name,
                kind: session.kind,
                expires_at: session.expires_at,
            });
        }

        let raw_cookie = extract_unique_cookie(&parts.headers, SESSION_COOKIE_NAME)?
            .ok_or(AuthError::Unauthorized)?;
        let session = state
            .auth
            .authenticate_web_session_cookie(&raw_cookie)
            .await?;

        if !is_safe_http_method(&parts.method) {
            let allowed_origins = state.auth.allowed_csrf_origins();
            enforce_cookie_csrf(&parts.headers, &allowed_origins, session.csrf_token_hash())?;
        }

        Ok(OwnerPrincipal {
            session_id: session.session_id,
            subject: session.subject,
            email: session.email,
            name: session.name,
            kind: session.kind,
            expires_at: session.expires_at,
        })
    }
}

impl FromRequestParts<AppState> for WorkerPrincipal {
    type Rejection = AuthError;

    async fn from_request_parts(
        parts: &mut Parts,
        state: &AppState,
    ) -> Result<Self, Self::Rejection> {
        let bearer = extract_single_bearer_token(&parts.headers)?;
        let record = state.auth.authenticate_worker_token(&bearer).await?;
        Ok(WorkerPrincipal {
            token_id: record.token_id,
            org_id: record.org_id,
            agent_id: record.agent_id,
            label: record.label,
            comms_room_id: record.comms_room_id,
            comms_turn_id: record.comms_turn_id,
            chat_session_id: record.chat_session_id,
            chat_turn_id: record.chat_turn_id,
            expires_at: record.expires_at,
        })
    }
}

pub(crate) fn is_safe_http_method(method: &Method) -> bool {
    matches!(*method, Method::GET | Method::HEAD | Method::OPTIONS)
}

/// Validates both `Origin` against `allowed_csrf_origins` (configured `DISPATCH_WEB_ORIGIN`
/// entries plus `DISPATCH_PUBLIC_URL`) and the session-bound `X-Dispatch-Csrf` header in
/// constant time.
fn enforce_cookie_csrf(
    headers: &HeaderMap,
    allowed_csrf_origins: &[String],
    expected_csrf_hash: Option<&[u8; 32]>,
) -> Result<(), AuthError> {
    let origin_values: Vec<_> = headers.get_all(header::ORIGIN).iter().collect();
    if origin_values.len() != 1 {
        return Err(AuthError::CsrfRejected);
    }
    let raw_origin = origin_values[0]
        .to_str()
        .map_err(|_| AuthError::CsrfRejected)?;
    let canonical_origin = canonicalize_strict_origin(raw_origin).ok_or(AuthError::CsrfRejected)?;
    if !allowed_csrf_origins
        .iter()
        .filter_map(|configured| canonicalize_strict_origin(configured))
        .any(|configured| configured == canonical_origin)
    {
        return Err(AuthError::CsrfRejected);
    }

    let expected_hash = expected_csrf_hash.ok_or(AuthError::CsrfRejected)?;
    let csrf_values: Vec<_> = headers.get_all(CSRF_HEADER_NAME).iter().collect();
    if csrf_values.len() != 1 {
        return Err(AuthError::CsrfRejected);
    }
    let raw_csrf = csrf_values[0]
        .to_str()
        .map_err(|_| AuthError::CsrfRejected)?
        .trim();
    if raw_csrf.is_empty() {
        return Err(AuthError::CsrfRejected);
    }
    let candidate_hash = hash_csrf_token(raw_csrf);
    if !constant_time_eq_digest(expected_hash, &candidate_hash) {
        return Err(AuthError::CsrfRejected);
    }

    Ok(())
}

/// Extracts a single `Authorization: Bearer <token>` value, failing closed on missing,
/// duplicate, non-Bearer, or whitespace-containing tokens.
pub(crate) fn extract_single_bearer_token(headers: &HeaderMap) -> Result<String, AuthError> {
    let values: Vec<_> = headers.get_all(header::AUTHORIZATION).iter().collect();
    if values.len() != 1 {
        return Err(AuthError::Unauthorized);
    }
    let raw = values[0]
        .to_str()
        .map_err(|_| AuthError::Unauthorized)?
        .trim();
    let Some((scheme, rest)) = raw.split_once(char::is_whitespace) else {
        return Err(AuthError::Unauthorized);
    };
    if !scheme.eq_ignore_ascii_case("bearer") {
        return Err(AuthError::Unauthorized);
    }
    let token = rest.trim();
    if token.is_empty() || token.bytes().any(|b| !b.is_ascii_graphic()) {
        return Err(AuthError::Unauthorized);
    }
    Ok(token.to_string())
}

/// Extracts a cookie value by `name` across all `Cookie` headers.
///
/// Unrelated malformed or valueless cookie segments (e.g., third-party flag cookies) are ignored,
/// while any malformed, empty, or conflicting duplicate segment targeting `name` fails closed.
pub(crate) fn extract_unique_cookie(
    headers: &HeaderMap,
    name: &str,
) -> Result<Option<String>, AuthError> {
    let mut found: Option<String> = None;
    for header_value in headers.get_all(header::COOKIE) {
        let raw = header_value.to_str().map_err(|_| AuthError::Unauthorized)?;
        for segment in raw.split(';') {
            let trimmed = segment.trim();
            if trimmed.is_empty() {
                continue;
            }
            let Some((raw_name, _)) = trimmed.split_once('=') else {
                if trimmed == name {
                    return Err(AuthError::Unauthorized);
                }
                continue;
            };
            if raw_name.trim() != name {
                continue;
            }
            let parsed = Cookie::parse(trimmed).map_err(|_| AuthError::Unauthorized)?;
            let value = parsed.value().trim();
            if value.is_empty() || value.bytes().any(|b| !b.is_ascii_graphic()) {
                return Err(AuthError::Unauthorized);
            }
            if let Some(existing) = &found {
                if existing != value {
                    return Err(AuthError::Unauthorized);
                }
            } else {
                found = Some(value.to_string());
            }
        }
    }
    Ok(found)
}

#[cfg(test)]
mod tests {
    use axum::http::HeaderValue;

    use super::*;

    #[test]
    fn extract_unique_cookie_ignores_unrelated_malformed_segments_and_fails_closed_on_target() {
        let mut headers = HeaderMap::new();
        headers.insert(
            header::COOKIE,
            HeaderValue::from_static("flag_cookie; ; bad=val=ue; dispatch_session=dsp_sess_abc123"),
        );
        assert_eq!(
            extract_unique_cookie(&headers, "dispatch_session").unwrap(),
            Some("dsp_sess_abc123".to_string())
        );

        let mut malformed_target = HeaderMap::new();
        malformed_target.insert(header::COOKIE, HeaderValue::from_static("dispatch_session"));
        assert!(extract_unique_cookie(&malformed_target, "dispatch_session").is_err());

        let mut empty_target = HeaderMap::new();
        empty_target.insert(
            header::COOKIE,
            HeaderValue::from_static("dispatch_session="),
        );
        assert!(extract_unique_cookie(&empty_target, "dispatch_session").is_err());

        let mut conflicting = HeaderMap::new();
        conflicting.insert(
            header::COOKIE,
            HeaderValue::from_static("dispatch_session=one; dispatch_session=two"),
        );
        assert!(extract_unique_cookie(&conflicting, "dispatch_session").is_err());
    }
}
