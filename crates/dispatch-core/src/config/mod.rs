//! Server, OIDC, object-store, and network-boundary configuration parsing and validation.

mod env;
mod error;
mod network;
mod object_store;
mod oidc;
mod server;
mod urls;

pub use self::error::ConfigError;
pub use self::network::{
    canonicalize_ip_addr, canonicalize_strict_origin, is_strict_origin, parse_origins,
    parse_trusted_proxy_ips,
};
pub use self::object_store::{
    MAX_OBJECT_STORE_KEY_SEGMENT_LEN, MAX_OBJECT_STORE_LOG_RETENTION_DAYS, ObjectStoreBackend,
    ObjectStoreConfig,
};
pub use self::oidc::OidcConfig;
pub use self::server::ServerConfig;

#[cfg(test)]
mod tests;
