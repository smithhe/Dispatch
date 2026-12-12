//! Native per-agent Linear `actor=app` OAuth identities, attributed GraphQL operations,
//! `@mention` / `AgentSession` routing, and immediate `<2s` `AgentSession` acknowledgements.
//!
//! Architecture overview:
//! - [`registry`] & [`store`]: Org-scoped registration and persistence of non-secret Linear
//!   `actor=app` OAuth app metadata strictly limited to persistent addressable organizational
//!   agents (`AgentSeatKind::AddressableOrgAgent`). Internal reviewer seats are rejected fail-closed.
//! - [`oauth`]: Zeroizing, secret-redacting OAuth 2.0 token store and `actor=app` token exchange
//!   and proactive refresh client (`authorization_code`, `refresh_token`, `client_credentials`).
//! - [`graphql`]: Per-agent attributed GraphQL mutations (`assign_agent_delegate` setting ONLY
//!   `delegateId` without touching human `assigneeId`, `post_attributed_comment`, `viewer` check,
//!   and `agentActivityCreate`).
//! - [`routing`]: Inbound `NormalizedLinearEvent` (`Comment`, `Issue`, `AgentSession`) router with
//!   code-block/email-safe `@mention` extraction preserving distinct `human_assignee_id` and
//!   `agent_delegate_id` fields.
//! - [`ack`]: Immediate `<2s` Dispatch-side `AgentSession` acknowledgement service reporting
//!   truthful agent availability (`Available`, `Busy`, `Paused`, `Offline`) with bounded
//!   idempotent deduplication and latency SLA measurement.

pub mod ack;
pub mod config;
pub mod graphql;
pub mod oauth;
pub mod registry;
pub mod routing;
pub mod store;

use std::time::Duration;

use dispatch_core::{AgentId, IdError, OrgId};
use thiserror::Error;

use crate::db::DbError;

pub use ack::{
    AgentAvailability, AgentAvailabilityProvider, AgentSessionAckOutcome, AgentSessionAckReceipt,
    AgentSessionAckService, InMemoryAgentAvailabilityProvider,
};
pub use config::{
    DEFAULT_ACK_DEDUPE_CAPACITY, DEFAULT_ACK_DEDUPE_TTL, DEFAULT_ACK_HTTP_TIMEOUT, DEFAULT_ACK_SLA,
    DEFAULT_HTTP_TIMEOUT, DEFAULT_LINEAR_GRAPHQL_URL, DEFAULT_LINEAR_OAUTH_AUTHORIZE_URL,
    DEFAULT_LINEAR_OAUTH_TOKEN_URL, DEFAULT_MAX_RESPONSE_BYTES, DEFAULT_TOKEN_REFRESH_LEEWAY,
    DEFAULT_USER_AGENT, LinearIdentitiesConfig, MAX_TOKEN_REFRESH_LEEWAY,
};
pub use graphql::{
    AgentActivityKind, AgentDelegateUpdateResult, AgentIdentityGraphqlService,
    AttributedCommentResult, CreateAgentActivityInput, CreatedAgentActivity,
    IssueAssignmentSnapshot, LinearAgentGraphqlClient, LinearViewerIdentity,
    RawCommentCreateResult, ReqwestLinearAgentGraphqlClient,
};
pub use oauth::{
    InMemoryLinearAgentTokenStore, LinearAgentToken, LinearAgentTokenStore,
    LinearOAuthAppCredentials, LinearOAuthClient, OAuthSecret,
};
pub use registry::{
    AgentIdentityEligibility, AgentSeatKind, LinearAgentIdentity, LinearIdentityRegistry,
    RegisterLinearAgentIdentityRequest, normalize_mention_handle,
};
pub use routing::{AgentRoutingAction, LinearEventRouter, extract_mention_handles};
pub use store::{InMemoryLinearIdentityStore, LinearIdentityStore, PostgresLinearIdentityStore};

/// Typed errors returned by the Linear native agent identity subsystem.
#[derive(Debug, Error)]
pub enum LinearIdentityError {
    #[error(
        "agent `{agent_id}` is an internal reviewer seat and cannot register a Linear OAuth app identity"
    )]
    InternalReviewerSeatNotAllowed { agent_id: AgentId },
    #[error("agent `{agent_id}` was not found in organization `{org_id}` roster")]
    AgentNotFound { org_id: OrgId, agent_id: AgentId },
    #[error(
        "no Linear agent identity registered for agent `{agent_id}` in organization `{org_id}`"
    )]
    IdentityNotFound { org_id: OrgId, agent_id: AgentId },
    #[error("Linear agent identity for agent `{agent_id}` in organization `{org_id}` is disabled")]
    IdentityDisabled { org_id: OrgId, agent_id: AgentId },
    #[error("no OAuth token stored for agent `{agent_id}` in organization `{org_id}`")]
    TokenNotFound { org_id: OrgId, agent_id: AgentId },
    #[error(
        "OAuth token for agent `{agent_id}` in organization `{org_id}` is expired and cannot be refreshed"
    )]
    TokenExpired { org_id: OrgId, agent_id: AgentId },
    #[error("invalid mention handle: {reason}")]
    InvalidMentionHandle { reason: String },
    #[error("invalid field `{field}`: {reason}")]
    InvalidField { field: &'static str, reason: String },
    #[error("invalid configuration for `{field}`: {reason}")]
    InvalidConfig { field: &'static str, reason: String },
    #[error("identity conflict: {0}")]
    Conflict(String),
    #[error("Linear OAuth token exchange failed (status {status:?}): {reason}")]
    OAuthExchange { status: Option<u16>, reason: String },
    #[error("Linear GraphQL response contained errors: {0}")]
    GraphQl(String),
    #[error("HTTP transport error: {0}")]
    Http(String),
    #[error("Linear HTTP endpoint returned status {status}: {body_snippet}")]
    HttpStatus { status: u16, body_snippet: String },
    #[error("Linear endpoint rejected authentication (status {status}): {reason}")]
    AuthRejected { status: u16, reason: String },
    #[error("HTTP response exceeded maximum allowed size of {max_bytes} bytes")]
    ResponseTooLarge { max_bytes: usize },
    #[error("failed to decode Linear response payload: {0}")]
    Decode(String),
    #[error("AgentSession `{session_id}` acknowledgement timed out after {timeout:?}")]
    AckTimeout {
        session_id: String,
        timeout: Duration,
    },
    #[error(transparent)]
    Database(#[from] DbError),
    #[error(transparent)]
    Id(#[from] IdError),
}
