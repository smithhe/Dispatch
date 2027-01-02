//! Errors from Linear subscriptions and HTTP catch-up queries.

use std::time::Duration;

use thiserror::Error;

use super::events::ResourceKind;
use super::protocol::ProtocolError;

/// Errors produced by the Linear subscription and catch-up client.
#[derive(Debug, Error)]
pub enum LinearSyncError {
    #[error("missing required credential `{0}`")]
    MissingCredential(&'static str),
    #[error("invalid endpoint for `{field}`: {reason}")]
    InvalidEndpoint { field: &'static str, reason: String },
    #[error("invalid configuration for `{field}`: {reason}")]
    InvalidConfig { field: &'static str, reason: String },
    #[error("HTTP request failed: {0}")]
    Http(String),
    #[error("GraphQL endpoint returned HTTP status {status}: {body_snippet}")]
    HttpStatus { status: u16, body_snippet: String },
    #[error("HTTP response exceeded maximum allowed size of {max_bytes} bytes")]
    ResponseTooLarge { max_bytes: usize },
    #[error("GraphQL response contained errors: {0}")]
    GraphQl(String),
    #[error("failed to parse GraphQL payload: {0}")]
    Decode(String),
    #[error(
        "catch-up pagination safety cap exceeded for {resource:?} after {pages_fetched} pages (max {max_pages})"
    )]
    CatchUpLimitExceeded {
        resource: ResourceKind,
        pages_fetched: usize,
        max_pages: usize,
    },
    #[error("authentication rejected by Linear endpoint (code {code}): {reason}")]
    AuthRejected { code: u16, reason: String },
    #[error("fatal WebSocket protocol rejection (code {code}): {reason}")]
    FatalProtocolRejection { code: u16, reason: String },
    #[error("WebSocket transport error: {0}")]
    WebSocket(String),
    #[error("graphql-transport-ws handshake timed out after {0:?}")]
    HandshakeTimeout(Duration),
    #[error("graphql-transport-ws keepalive pong timed out after {0:?}")]
    KeepaliveTimeout(Duration),
    #[error(transparent)]
    Protocol(#[from] ProtocolError),
}
