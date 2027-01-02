//! OIDC and PKCE owner-authentication configuration.

/// Configuration for standard OIDC + PKCE owner authentication (e.g. Pocket ID).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OidcConfig {
    pub issuer_url: Option<String>,
    pub client_id: Option<String>,
    pub redirect_uri: String,
    pub desktop_redirect_uri: String,
    pub scopes: Vec<String>,
    pub allowed_subject: Option<String>,
}

impl OidcConfig {
    /// Returns true only when OIDC is fully configured for fail-closed single-owner login
    /// (`OIDC_ISSUER_URL`, `OIDC_CLIENT_ID`, and `OIDC_ALLOWED_SUBJECT` are all non-empty).
    pub fn is_configured(&self) -> bool {
        let non_empty =
            |v: &Option<String>| v.as_deref().map(str::trim).is_some_and(|s| !s.is_empty());
        non_empty(&self.issuer_url)
            && non_empty(&self.client_id)
            && non_empty(&self.allowed_subject)
    }
}
