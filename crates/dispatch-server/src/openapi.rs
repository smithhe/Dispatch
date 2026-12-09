//! OpenAPI v3.1 specification definition and deterministic JSON renderer for `dispatch-server`.

use std::collections::BTreeMap;

use dispatch_core::{
    AgentId, CredentialId, ExecutionGuardrails, GoalGuardrails, ObjectStoreBackend, OrgId,
    RuntimeKind, TicketStage,
};
use serde_json::{Map, Value};
use utoipa::openapi::security::{ApiKey, ApiKeyValue, HttpAuthScheme, HttpBuilder, SecurityScheme};
use utoipa::{Modify, OpenApi};

use crate::auth::handlers::{
    CsrfTokenResponse, DesktopExchangeRequest, DesktopExchangeResponse, DesktopOwnerSummary,
    DesktopStartResponse, IssueWorkerTokenRequest, IssueWorkerTokenResponse, LogoutResponse,
    OwnerMeResponse, RevokeWorkerTokenResponse, WorkerMeResponse,
};
use crate::auth::{CSRF_HEADER_NAME, ErrorResponse, SESSION_COOKIE_NAME, SessionKind};
use crate::{HealthResponse, MetaResponse};

/// OpenAPI v3.1 contract for the Dispatch HTTP API.
#[derive(OpenApi)]
#[openapi(
    info(
        title = "Dispatch API",
        version = env!("CARGO_PKG_VERSION"),
        description = "HTTP API contract for the Dispatch orchestration server.",
        license(name = "MIT")
    ),
    paths(
        crate::healthz,
        crate::meta,
        crate::auth::handlers::web_login,
        crate::auth::handlers::web_callback,
        crate::auth::handlers::desktop_start,
        crate::auth::handlers::desktop_exchange,
        crate::auth::handlers::auth_me,
        crate::auth::handlers::auth_csrf,
        crate::auth::handlers::auth_logout,
        crate::auth::handlers::issue_worker_token,
        crate::auth::handlers::revoke_worker_token,
        crate::auth::handlers::worker_me
    ),
    components(
        schemas(
            HealthResponse,
            MetaResponse,
            TicketStage,
            RuntimeKind,
            ObjectStoreBackend,
            ExecutionGuardrails,
            GoalGuardrails,
            OrgId,
            AgentId,
            CredentialId,
            ErrorResponse,
            SessionKind,
            OwnerMeResponse,
            CsrfTokenResponse,
            LogoutResponse,
            DesktopStartResponse,
            DesktopExchangeRequest,
            DesktopOwnerSummary,
            DesktopExchangeResponse,
            IssueWorkerTokenRequest,
            IssueWorkerTokenResponse,
            RevokeWorkerTokenResponse,
            WorkerMeResponse
        )
    ),
    modifiers(&SecurityAddon),
    tags(
        (name = "system", description = "Service health and public capability metadata"),
        (name = "auth", description = "Owner OIDC + PKCE sessions, CSRF protection, and worker token administration"),
        (name = "worker", description = "Agent worker bearer-token endpoints")
    )
)]
pub struct ApiDoc;

struct SecurityAddon;

impl Modify for SecurityAddon {
    fn modify(&self, openapi: &mut utoipa::openapi::OpenApi) {
        let components = openapi.components.get_or_insert_with(Default::default);
        components.add_security_scheme(
            "owner_cookie",
            SecurityScheme::ApiKey(ApiKey::Cookie(ApiKeyValue::with_description(
                SESSION_COOKIE_NAME,
                "HttpOnly owner session cookie issued after Web OIDC + PKCE login.",
            ))),
        );
        components.add_security_scheme(
            "csrf_token",
            SecurityScheme::ApiKey(ApiKey::Header(ApiKeyValue::with_description(
                CSRF_HEADER_NAME,
                "Session-bound CSRF header required on state-changing requests authenticated via the owner session cookie.",
            ))),
        );
        components.add_security_scheme(
            "owner_bearer",
            SecurityScheme::Http(
                HttpBuilder::new()
                    .scheme(HttpAuthScheme::Bearer)
                    .bearer_format("opaque")
                    .description(Some(
                        "Revocable native desktop/mobile owner bearer token issued via desktop PKCE exchange.",
                    ))
                    .build(),
            ),
        );
        components.add_security_scheme(
            "worker_bearer",
            SecurityScheme::Http(
                HttpBuilder::new()
                    .scheme(HttpAuthScheme::Bearer)
                    .bearer_format("opaque")
                    .description(Some(
                        "Revocable agent worker bearer token bound to an organization and agent identity.",
                    ))
                    .build(),
            ),
        );
    }
}

/// Builds the typed [`utoipa::openapi::OpenApi`] document for Dispatch.
pub fn build_openapi() -> utoipa::openapi::OpenApi {
    ApiDoc::openapi()
}

/// Renders the OpenAPI v3.1 document as pretty-printed, canonically key-sorted JSON
/// ending with a trailing newline.
pub fn render_openapi_json() -> Result<String, serde_json::Error> {
    let value = serde_json::to_value(build_openapi())?;
    let canonical = canonicalize_json(value);
    let mut rendered = serde_json::to_string_pretty(&canonical)?;
    rendered.push('\n');
    Ok(rendered)
}

fn canonicalize_json(value: Value) -> Value {
    match value {
        Value::Object(map) => {
            let sorted: BTreeMap<String, Value> = map
                .into_iter()
                .map(|(key, val)| (key, canonicalize_json(val)))
                .collect();
            let mut out = Map::with_capacity(sorted.len());
            for (key, val) in sorted {
                out.insert(key, val);
            }
            Value::Object(out)
        }
        Value::Array(items) => Value::Array(items.into_iter().map(canonicalize_json).collect()),
        other => other,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use serde_json::Value;

    use super::*;

    fn assert_keys_sorted_recursively(value: &Value, pointer: &str) {
        match value {
            Value::Object(map) => {
                let keys: Vec<&str> = map.keys().map(String::as_str).collect();
                let mut sorted = keys.clone();
                sorted.sort_unstable();
                assert_eq!(
                    keys, sorted,
                    "JSON object keys at {pointer} must be canonically sorted"
                );
                for (key, child) in map {
                    assert_keys_sorted_recursively(child, &format!("{pointer}/{key}"));
                }
            }
            Value::Array(items) => {
                for (idx, item) in items.iter().enumerate() {
                    assert_keys_sorted_recursively(item, &format!("{pointer}[{idx}]"));
                }
            }
            _ => {}
        }
    }

    #[test]
    fn openapi_spec_covers_all_routes_schemas_security_schemes_and_is_secret_free() {
        let first = render_openapi_json().expect("render openapi json");
        let second = render_openapi_json().expect("render openapi json deterministically");
        assert_eq!(first, second, "OpenAPI export must be deterministic");
        assert!(
            first.ends_with('\n'),
            "OpenAPI JSON must end with a trailing newline"
        );

        let doc: Value = serde_json::from_str(&first).expect("valid json");
        assert_keys_sorted_recursively(&doc, "$");
        assert_eq!(doc["openapi"], "3.1.0");
        assert_eq!(doc["info"]["title"], "Dispatch API");

        let paths = doc["paths"].as_object().expect("paths object");
        let expected_operations: BTreeSet<(&str, &str)> = BTreeSet::from([
            ("/healthz", "get"),
            ("/api/v1/meta", "get"),
            ("/api/v1/auth/login", "get"),
            ("/api/v1/auth/callback", "get"),
            ("/api/v1/auth/desktop/start", "post"),
            ("/api/v1/auth/desktop/exchange", "post"),
            ("/api/v1/auth/me", "get"),
            ("/api/v1/auth/csrf", "get"),
            ("/api/v1/auth/logout", "post"),
            ("/api/v1/auth/worker-tokens", "post"),
            ("/api/v1/auth/worker-tokens/{token_id}/revoke", "post"),
            ("/api/v1/worker/me", "get"),
        ]);

        let mut actual_operations = BTreeSet::new();
        for (path, item) in paths {
            let item_obj = item.as_object().expect("path item object");
            for method in ["get", "post", "put", "patch", "delete", "head", "options"] {
                if item_obj.contains_key(method) {
                    actual_operations.insert((path.as_str(), method));
                }
            }
        }
        assert_eq!(actual_operations, expected_operations);

        let schemas = doc["components"]["schemas"]
            .as_object()
            .expect("components.schemas object");
        for expected_schema in [
            "HealthResponse",
            "MetaResponse",
            "TicketStage",
            "RuntimeKind",
            "ObjectStoreBackend",
            "ExecutionGuardrails",
            "GoalGuardrails",
            "OrgId",
            "AgentId",
            "CredentialId",
            "ErrorResponse",
            "SessionKind",
            "OwnerMeResponse",
            "CsrfTokenResponse",
            "LogoutResponse",
            "DesktopStartResponse",
            "DesktopExchangeRequest",
            "DesktopOwnerSummary",
            "DesktopExchangeResponse",
            "IssueWorkerTokenRequest",
            "IssueWorkerTokenResponse",
            "RevokeWorkerTokenResponse",
            "WorkerMeResponse",
        ] {
            assert!(
                schemas.contains_key(expected_schema),
                "missing expected component schema {expected_schema}"
            );
        }

        let security_schemes = doc["components"]["securitySchemes"]
            .as_object()
            .expect("components.securitySchemes object");
        assert_eq!(
            security_schemes["owner_cookie"]["in"], "cookie",
            "owner_cookie must be a cookie apiKey scheme"
        );
        assert_eq!(
            security_schemes["owner_cookie"]["name"],
            SESSION_COOKIE_NAME
        );
        assert_eq!(
            security_schemes["csrf_token"]["in"], "header",
            "csrf_token must be a header apiKey scheme"
        );
        assert_eq!(security_schemes["csrf_token"]["name"], CSRF_HEADER_NAME);
        assert_eq!(security_schemes["owner_bearer"]["scheme"], "bearer");
        assert_eq!(security_schemes["worker_bearer"]["scheme"], "bearer");

        let lowered = first.to_ascii_lowercase();
        for forbidden in [
            "secret_access_key",
            "database_url",
            "dsp_sess_",
            "dsp_own_",
            "dsp_wrk_",
            "dsp_tx_",
            "dsp_flow_",
            "private_key",
            "password",
        ] {
            assert!(
                !lowered.contains(forbidden),
                "OpenAPI spec must not contain sensitive marker `{forbidden}`"
            );
        }
    }
}
