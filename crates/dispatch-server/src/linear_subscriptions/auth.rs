//! Linear credentials and authorization header formatting.

use std::fmt;

/// Secret wrapper that never prints its underlying value in `Debug` output.
#[derive(Clone, PartialEq, Eq)]
pub struct SecretString(String);

impl SecretString {
    pub fn new(value: impl Into<String>) -> Self {
        Self(value.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }

    pub fn is_empty(&self) -> bool {
        self.0.trim().is_empty()
    }
}

impl fmt::Debug for SecretString {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("[REDACTED]")
    }
}

/// Authentication method for Linear GraphQL HTTP and WebSocket connections.
#[derive(Clone, PartialEq, Eq)]
pub enum LinearAuth {
    /// Linear Personal API key (`Authorization: <api_key>`).
    PersonalApiKey(SecretString),
    /// Linear OAuth 2.0 bearer token (`Authorization: Bearer <token>`).
    OAuthBearer(SecretString),
}

impl LinearAuth {
    pub fn personal_api_key(key: impl Into<String>) -> Self {
        Self::PersonalApiKey(SecretString::new(key))
    }

    /// Creates an OAuth 2.0 bearer credential, normalizing away an optional leading `Bearer `
    /// prefix so callers cannot accidentally double-prefix the `Authorization` header and
    /// [`Self::raw_secret`] always returns the bare token for redaction.
    pub fn oauth_bearer(token: impl Into<String>) -> Self {
        let raw = token.into();
        let trimmed = raw.trim();
        let stripped = strip_bearer_prefix(trimmed);
        Self::OAuthBearer(SecretString::new(stripped))
    }

    pub const fn auth_mode(&self) -> &'static str {
        match self {
            Self::PersonalApiKey(_) => "personal_api_key",
            Self::OAuthBearer(_) => "oauth_bearer",
        }
    }

    pub const fn credential_env_key(&self) -> &'static str {
        match self {
            Self::PersonalApiKey(_) => "LINEAR_API_KEY",
            Self::OAuthBearer(_) => "LINEAR_OAUTH_TOKEN",
        }
    }

    pub fn authorization_header_value(&self) -> String {
        match self {
            Self::PersonalApiKey(secret) => secret.expose().trim().to_string(),
            Self::OAuthBearer(secret) => format!("Bearer {}", secret.expose().trim()),
        }
    }

    pub fn raw_secret(&self) -> &str {
        match self {
            Self::PersonalApiKey(secret) | Self::OAuthBearer(secret) => secret.expose().trim(),
        }
    }

    pub fn is_empty(&self) -> bool {
        self.raw_secret().is_empty()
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

impl fmt::Debug for LinearAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::PersonalApiKey(_) => f
                .debug_tuple("PersonalApiKey")
                .field(&"[REDACTED]")
                .finish(),
            Self::OAuthBearer(_) => f.debug_tuple("OAuthBearer").field(&"[REDACTED]").finish(),
        }
    }
}
